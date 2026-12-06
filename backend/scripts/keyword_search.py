import argparse
import contextlib
import io
import json
import os
import signal
import sys
import threading
import traceback
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from _bootstrap import ensure_import_paths

import requests

ROOT = Path(__file__).resolve().parents[2]
DL_LIT_PROJECT = ROOT / 'dl_lit_project'
ensure_import_paths(__file__)
if str(DL_LIT_PROJECT) not in sys.path:
    sys.path.insert(0, str(DL_LIT_PROJECT))

from dl_lit.OpenAlexScraper import (
    citing_works_url,
    fetch_citing_work_ids,
    fetch_work_details_batch,
)
from dl_lit.db_manager import DatabaseManager
from dl_lit.identifiers import (
    extract_doi_lower,
    normalize_openalex_id_strict,
    openalex_work_to_record,
)
from dl_lit.keyword_search import (
    normalize_topic_ids,
    search_credits_per_page,
    SORT_OPTIONS,
    count_openalex,
    dedupe_results,
    effective_max_results,
    search_openalex,
)
from dl_lit.utils import (
    OpenAlexRateLimitExceeded,
    OpenAlexRedirectNotFollowed,
    get_global_rate_limiter,
    get_openalex_session,
    openalex_request_json,
    redact_openalex_key,
    redact_openalex_request_error,
)
from reference_expansion import (
    DEFAULT_INCLUDE_DOWNSTREAM,
    DEFAULT_INCLUDE_UPSTREAM,
    DEFAULT_MAX_RELATED,
    DEFAULT_RELATED_DEPTH,
    DEFAULT_RELATED_DEPTH_UPSTREAM,
)

STUB_RESULTS = [
    {
        'id': 'W2175056322',
        'openalex_id': 'W2175056322',
        'title': 'The New Institutional Economics',
        'authors': 'Ronald H. Coase',
        'year': 2002,
        'type': 'book-chapter',
        'doi': '10.1017/cbo9780511613807.002',
    },
    {
        'id': 'W2015930340',
        'openalex_id': 'W2015930340',
        'title': 'The Nature of the Firm',
        'authors': 'Ronald H. Coase',
        'year': 1937,
        'type': 'journal-article',
        'doi': '10.1111/j.1468-0335.1937.tb00002.x',
    },
]

OPENALEX_WORKS_URL = 'https://api.openalex.org/works'
OPENALEX_SELECT = (
    'id,doi,display_name,authorships,publication_year,type,'
    'abstract_inverted_index,keywords,primary_location,open_access,biblio,'
    'referenced_works,cited_by_api_url,referenced_works_count,cited_by_count'
)
normalize_openalex_id = normalize_openalex_id_strict
normalize_doi = extract_doi_lower
openalex_result_to_record = openalex_work_to_record  # former name; seed_expand imports it


def _normalize_candidate_id(value):
    norm = normalize_openalex_id(value)
    return norm


def _openalex_get(params, mailto=None, retries=3):
    request_params = dict(params)
    if mailto:
        request_params['mailto'] = mailto
    try:
        return openalex_request_json(
            url=OPENALEX_WORKS_URL,
            params=request_params,
            headers={'Accept': 'application/json'},
            timeout=30,
            session=get_openalex_session(),
            rate_limiter=get_global_rate_limiter(),
            retries=retries,
        )
    except requests.RequestException as exc:
        raise redact_openalex_request_error(exc) from None


def fetch_work_by_openalex_id(openalex_id, mailto=None):
    work_id = normalize_openalex_id(openalex_id)
    if not work_id:
        return None
    data = _openalex_get({'filter': f'openalex_id:{work_id}', 'per-page': 1, 'select': OPENALEX_SELECT}, mailto=mailto)
    results = data.get('results') or []
    return results[0] if results else None


def fetch_work_by_doi(doi, mailto=None):
    norm = normalize_doi(doi)
    if not norm:
        return None
    data = _openalex_get({'filter': f'doi:{norm}', 'per-page': 1, 'select': OPENALEX_SELECT}, mailto=mailto)
    results = data.get('results') or []
    return results[0] if results else None


def _to_openalex_like(work):
    if not isinstance(work, dict):
        return None

    item_id = work.get('id') or work.get('openalex_id')
    item_id = normalize_openalex_id(item_id) or item_id
    if not item_id:
        return None
    if not str(item_id).startswith('http'):
        item_id = f'https://openalex.org/{item_id}'

    if work.get('authorships'):
        authorships = work.get('authorships')
    else:
        authorships = [
            {'author': {'display_name': name}}
            for name in (work.get('authors') or [])
            if isinstance(name, str) and name.strip()
        ]

    display_name = work.get('display_name') or work.get('title')
    out = {
        'id': item_id,
        'doi': work.get('doi'),
        'display_name': display_name,
        'authorships': authorships,
        'publication_year': work.get('publication_year') or work.get('year'),
        'type': work.get('type'),
        'abstract_inverted_index': work.get('abstract_inverted_index') or work.get('abstract'),
        'keywords': work.get('keywords') or [],
        'primary_location': work.get('primary_location') or {'source': {'display_name': work.get('source')}},
        'open_access': work.get('open_access') or {},
        'biblio': work.get('biblio') or {},
        'referenced_works': work.get('referenced_works') or [],
        'cited_by_api_url': work.get('cited_by_api_url'),
        'referenced_works_count': work.get('referenced_works_count'),
        'cited_by_count': work.get('cited_by_count'),
    }
    return out


def _dedupe_openalex_items(items):
    seen = set()
    deduped = []
    for item in items:
        openalex_like = _to_openalex_like(item)
        if not openalex_like:
            continue
        key = openalex_like.get('id')
        if key in seen:
            continue
        seen.add(key)
        deduped.append(openalex_like)
    return deduped


def _extract_openalex_ids(items):
    out = []
    for ref in items:
        if isinstance(ref, str):
            norm = _normalize_candidate_id(ref)
            if norm:
                out.append(norm)
        elif isinstance(ref, dict):
            norm = _normalize_candidate_id(ref.get('id') or ref.get('openalex_id'))
            if norm:
                out.append(norm)
    return [rid for rid in out if rid]


def _extract_referenced_work_ids(work):
    refs = work.get('referenced_works') or []
    return _extract_openalex_ids(refs)


# How related papers are chosen when the expansion has to cap (spec line 12).
# Previously the cap was a plain slice of OpenAlex's arbitrary listing order;
# now the kept N are the top N by the requested sort. Relevance is intentionally
# absent: a pure expansion has no query term, so relevance_score is undefined.
RELATED_SORT_OPTIONS = {
    'most_cited': 'cited_by_count:desc',
    'newest': 'publication_date:desc',
}
DEFAULT_RELATED_SORT = 'most_cited'

# OpenAlex ORs ids in a single filter; keep batches well inside the URL limit.
_RELATED_RANK_BATCH = 50


def _resolve_related_sort(value):
    key = str(value or '').strip().lower()
    return key if key in RELATED_SORT_OPTIONS else DEFAULT_RELATED_SORT


def _rank_candidate_ids(ids, related_sort, max_related, mailto):
    """Rank ids by the chosen sort, then cap — never cap before ranking.

    Ranking happens across ALL ids (batched only because of URL length), so the
    kept N are the global top N, not the top N of whichever batch came first.
    Ids OpenAlex does not return keep their original order at the end, so a
    lookup failure degrades to the old behaviour instead of dropping works.
    """
    unique_ids = list(dict.fromkeys(ids))
    if not unique_ids:
        return []
    if not max_related or max_related <= 0 or len(unique_ids) <= max_related:
        return unique_ids

    sort_key = _resolve_related_sort(related_sort)
    metrics = {}
    for start in range(0, len(unique_ids), _RELATED_RANK_BATCH):
        batch = unique_ids[start:start + _RELATED_RANK_BATCH]
        try:
            data = _openalex_get(
                {
                    'filter': f"openalex_id:{'|'.join(batch)}",
                    'select': 'id,cited_by_count,publication_date',
                    'per-page': len(batch),
                    'sort': RELATED_SORT_OPTIONS[sort_key],
                },
                mailto=mailto,
            )
        except Exception:
            # A ranking lookup must never sink the whole expansion.
            continue
        for row in data.get('results') or []:
            norm = _normalize_candidate_id(row.get('id'))
            if norm:
                metrics[norm] = row

    if not metrics:
        return unique_ids[:max_related]

    def rank_value(candidate_id):
        row = metrics.get(candidate_id)
        if not row:
            return None
        if sort_key == 'newest':
            return str(row.get('publication_date') or '')
        return int(row.get('cited_by_count') or 0)

    ranked = [cid for cid in unique_ids if metrics.get(cid) is not None]
    unranked = [cid for cid in unique_ids if metrics.get(cid) is None]
    ranked.sort(key=rank_value, reverse=True)
    return (ranked + unranked)[:max_related]


# Reported in the payload (and on the search run) when OpenAlex quota stopped an expansion.
QUOTA_STOP_MESSAGE = 'OpenAlex quota exhausted; expansion stopped early. Results fetched before the stop are kept.'


def _quota_partial(exc):
    """The results a fetcher had before it raised OpenAlexRateLimitExceeded (D30, S-I1)."""
    return list(getattr(exc, 'partial', None) or [])


def _citing_metadata_from(items):
    """Citing rows by normalised id, in order; the first row wins."""
    known = {}
    for item in items or []:
        if isinstance(item, dict):
            norm = _normalize_candidate_id(item.get('openalex_id') or item.get('id'))
            if norm and norm not in known:
                known[norm] = item
    return known


def _citing_metadata(exc):
    """The citing works a quota-stopped citing fetch already returned, by normalised id."""
    return _citing_metadata_from(getattr(exc, 'partial_candidate_items', None))


def _details_after_quota(exc, candidate_ids, known=None):
    """A detail fetch stopped by quota: its partial details, plus one record for every candidate
    it did not return, so nothing already fetched is lost. That record is the metadata fetched
    earlier (``known``, e.g. a citing work) or, failing that, the bare id: ``{'openalex_id': id}``,
    which _to_openalex_like turns into an item without title or year."""
    details = _quota_partial(exc)
    have = {
        _normalize_candidate_id(d.get('openalex_id') or d.get('id'))
        for d in details
        if isinstance(d, dict)
    }
    known = known or {}
    for candidate in candidate_ids:
        norm = _normalize_candidate_id(candidate)
        if not norm or norm in have:
            continue
        have.add(norm)
        details.append(dict(known.get(norm) or {'openalex_id': candidate}))
    return details


def _fetch_upstream_candidates(
    work,
    rate_limiter,
    mailto,
    max_related,
    related_sort=DEFAULT_RELATED_SORT,
    *,
    with_rows=False,
    include_links=False,
    session=None,
    stop_event=None,
    billable=None,
):
    """The ids of the works citing ``work`` (one citing list, sorted by ``related_sort``, capped at
    ``max_related``). With ``with_rows`` it returns ``(ids, rows)``: the ids and their citing rows,
    both deduplicated by normalised OpenAlex id (first wins)."""
    # A stored URL that is not an OpenAlex one (the Crossref mapping's) gives way to `cites:`.
    cited_by_url = citing_works_url(work.get('cited_by_api_url'), work.get('id'))
    if not cited_by_url:
        # OpenAlex has removed cited_by_api_url from the works payload — it is
        # absent even when no `select` is given, so refetching the work cannot
        # recover it and upstream expansion silently returned nothing. Build the
        # equivalent `cites:` query ourselves.
        work_id = normalize_openalex_id(work.get('id'))
        if work_id:
            cited_by_url = f'{OPENALEX_WORKS_URL}?filter=cites:{work_id}'

    if not cited_by_url:
        return ([], []) if with_rows else []

    # Ask OpenAlex to order the cited-by feed, so the first page it paginates
    # already holds the top-ranked citing works rather than an arbitrary slice.
    sort_value = RELATED_SORT_OPTIONS[_resolve_related_sort(related_sort)]
    if 'sort=' not in cited_by_url:
        separator = '&' if '?' in cited_by_url else '?'
        cited_by_url = f'{cited_by_url}{separator}sort={sort_value}'

    options = {}
    if with_rows:
        options = {
            'include_links': include_links,
            'session': session,
            'stop_event': stop_event,
            'billable': billable,
        }
    try:
        citing_items = fetch_citing_work_ids(
            cited_by_url,
            rate_limiter,
            mailto=mailto or 'spott@wzb.eu',
            max_citations=max_related if max_related and max_related > 0 else 100,
            raise_on_quota=True,
            **options,
        )
    except OpenAlexRateLimitExceeded as exc:
        # The exception travels on; the works fetched before it go with it (their ids, and
        # their metadata in case the detail fetch for them hits the quota too).
        exc.partial_candidate_items = _quota_partial(exc)
        exc.partial_candidate_ids = list(dict.fromkeys(_extract_openalex_ids(exc.partial_candidate_items)))
        raise
    if not with_rows:
        return _extract_openalex_ids(citing_items)
    rows = _citing_metadata_from(citing_items)
    return list(rows), list(rows.values())


def _collect_candidate_ids(
    work,
    max_related,
    rate_limiter,
    mailto,
    direction='downstream',
    related_sort=DEFAULT_RELATED_SORT,
):
    downstream_ids = []
    upstream_ids = []

    if direction == 'downstream':
        downstream_ids = _extract_referenced_work_ids(work)
        if not downstream_ids and work.get('id'):
            refreshed = fetch_work_by_openalex_id(work.get('id'), mailto=mailto)
            if refreshed:
                refreshed_work = _to_openalex_like(refreshed) or work
                downstream_ids = _extract_referenced_work_ids(refreshed_work)
        # Rank first, then cap (spec line 12).
        return _rank_candidate_ids(downstream_ids, related_sort, max_related, mailto), []

    if direction == 'upstream':
        upstream_ids = _fetch_upstream_candidates(
            work,
            rate_limiter=rate_limiter,
            mailto=mailto,
            max_related=max_related,
            related_sort=related_sort,
        )
        return [], list(dict.fromkeys(upstream_ids))

    return [], []


# Keyword-crawl batching (D9): every request of a crawl goes through one pool of at most 8 in
# flight, is billable, refuses redirects and shares the crawl's stop event.
_CRAWL_IN_FLIGHT = 8
_CRAWL_BATCH = 100
_CRAWL_RANK_SELECT = 'id,cited_by_count,publication_date'


class _TerminatingFlag:
    """Set by the SIGTERM handler. A plain attribute, so the handler takes no lock: it may
    interrupt the main thread anywhere, even inside a crawl's own ``Event.set()``."""

    __slots__ = ('value',)

    def __init__(self):
        self.value = False

    def set(self):
        self.value = True

    def is_set(self):
        return self.value


_TERMINATING = _TerminatingFlag()


class _CrawlStopEvent(threading.Event):
    """A crawl's stop: its own event (quota) or the process-wide ``_TERMINATING`` (SIGTERM).

    Every stop check (before and after the limiter, the limiter's and the backoff's waits, the
    refill) goes through ``is_set``/``wait``. A wait already in progress when SIGTERM arrives ends
    when the unwinding crawl sets its own event (``_crawl_direction``'s ``except BaseException``).
    """

    def is_set(self):
        return threading.Event.is_set(self) or _TERMINATING.is_set()

    def wait(self, timeout=None):
        if self.is_set():
            return True
        return super().wait(timeout) or _TERMINATING.is_set()


def _new_stop_event():
    return _CrawlStopEvent()


def _id_batches(ids):
    return [ids[start:start + _CRAWL_BATCH] for start in range(0, len(ids), _CRAWL_BATCH)]


# A request that failed: the crawl warns and goes on without that batch. A JSON decode error
# is the ValueError of an unparsable answer.
_ORDINARY_CRAWL_FAILURES = (requests.RequestException, OpenAlexRedirectNotFollowed, json.JSONDecodeError)


def _run_crawl_requests(pool, tasks, stop_event):
    """Run ``tasks`` (``(key, fn)`` pairs, in order) with at most 8 in flight.

    Completed futures are inspected before every refill, and the stop event is checked right
    before each submission (a worker sets it when it sees the quota error, possibly before its
    own future has completed). Once it is set nothing new is submitted; the requests in flight
    are waited for and kept. Returns ``{key: (ok, result_or_exception)}`` for the submitted tasks.
    """
    outcomes = {}
    pending = {}
    remaining = iter(tasks)
    while True:
        while len(pending) < _CRAWL_IN_FLIGHT and not stop_event.is_set():
            task = next(remaining, None)
            if task is None:
                break
            key, fn = task
            if stop_event.is_set():  # recheck right before the submission
                break
            pending[pool.submit(fn)] = key
        if not pending:
            return outcomes
        done, _ = wait(list(pending), return_when=FIRST_COMPLETED)
        for future in done:
            key = pending.pop(future)
            try:
                outcomes[key] = (True, future.result())
            except OpenAlexRateLimitExceeded as exc:
                stop_event.set()  # already set by the worker; a no-op then
                outcomes[key] = (False, exc)
            except _ORDINARY_CRAWL_FAILURES as exc:  # an ordinary batch failure; the crawl continues
                outcomes[key] = (False, exc)
            # Anything else (a bug in row mapping, say) propagates: the run fails.


def _crawl_failures(outcomes, what):
    """Warn about ordinary failures; return the first quota error in request order, if any."""
    quota_error = None
    for key in sorted(outcomes):
        ok, value = outcomes[key]
        if ok:
            continue
        if isinstance(value, OpenAlexRateLimitExceeded):
            quota_error = quota_error or value
        else:
            print(f"[OpenAlex WARN] Expansion {what} request failed: {type(value).__name__}: {redact_openalex_key(value)}")
    return quota_error


def _crawl_rows(outcomes):
    """The rows of the successful batch requests, in request order."""
    for key in sorted(outcomes):
        ok, rows = outcomes[key]
        if ok:
            yield from rows


def _rank_kept_ids(unique_ids, metrics, related_sort, max_related):
    """The top ``max_related`` ids by the light rank rows, as _rank_candidate_ids orders them:
    ranked ids by the sort key descending (ties in candidate order), then the unranked ones."""
    sort_key = _resolve_related_sort(related_sort)

    def rank_value(candidate_id):
        row = metrics[candidate_id]
        if sort_key == 'newest':
            return str(row.get('publication_date') or '')
        return int(row.get('cited_by_count') or 0)

    ranked = [cid for cid in unique_ids if cid in metrics]
    unranked = [cid for cid in unique_ids if cid not in metrics]
    ranked.sort(key=rank_value, reverse=True)
    return (ranked + unranked)[:max_related]


def _downstream_level(pool, parents, level, max_depth, max_related, related_sort, mailto, rate_limiter, stop_event, held):
    """One downstream level: refresh → rank → detail, each phase after the one before.

    Returns ``(records per parent, quota error or None)``. ``held`` maps normalised ids to
    ``(row, has_links)`` for the rows this crawl already fetched.
    """
    links = level + 1 < max_depth

    def details(ids, include_links, select=None):
        def run():
            return fetch_work_details_batch(
                ids,
                rate_limiter,
                include_links=include_links,
                mailto=mailto,
                session=get_openalex_session(),
                select=select,
                stop_event=stop_event,
                billable=True,
                allow_redirects=False,
            )
        return run

    def phase(ids, include_links, select=None):
        batches = _id_batches(ids)
        tasks = [(index, details(batch, include_links, select)) for index, batch in enumerate(batches)]
        return batches, _run_crawl_requests(pool, tasks, stop_event)

    candidates = [_extract_referenced_work_ids(parent) for parent in parents]
    quota_error = None
    detail_quota = False

    # Refresh: parents without referenced_works, batched instead of one request each.
    refresh_ids = list(dict.fromkeys(
        norm
        for parent, ids in zip(parents, candidates)
        if not ids and parent.get('id')
        for norm in [_normalize_candidate_id(parent.get('id'))]
        if norm
    ))
    if refresh_ids:
        _, outcomes = phase(refresh_ids, True)
        refreshed = {}
        for row in _crawl_rows(outcomes):
            norm = _normalize_candidate_id(row.get('openalex_id'))
            if norm:
                refreshed.setdefault(norm, row)
                held[norm] = (row, True)
        quota_error = _crawl_failures(outcomes, 'refresh')
        for index, parent in enumerate(parents):
            if not candidates[index]:
                row = refreshed.get(_normalize_candidate_id(parent.get('id')))
                if row:
                    candidates[index] = _extract_openalex_ids(row.get('referenced_works') or [])

    candidates = [list(dict.fromkeys(ids)) for ids in candidates]
    capped = bool(max_related and max_related > 0)
    oversized = [capped and len(ids) > max_related for ids in candidates]

    # Rank: the light request, only for parents with more candidates than max_related.
    metrics = {}
    rank_ids = list(dict.fromkeys(cid for ids, big in zip(candidates, oversized) if big for cid in ids))
    if rank_ids and quota_error is None:
        _, outcomes = phase(rank_ids, False, _CRAWL_RANK_SELECT)
        for row in _crawl_rows(outcomes):
            norm = _normalize_candidate_id(row.get('openalex_id'))
            if norm:
                metrics.setdefault(norm, row)
        quota_error = _crawl_failures(outcomes, 'rank')
    kept = [
        _rank_kept_ids(ids, metrics, related_sort, max_related) if big else ids
        for ids, big in zip(candidates, oversized)
    ]

    # Detail: full rows only for the kept ids this crawl does not hold with the fields needed.
    # Ids whose detail batch hit the quota, or was never sent because of it, are kept as bare ids
    # (as _details_after_quota does); an ordinary failed batch leaves its ids unadded.
    bare_ids = set()
    if quota_error is None:
        detail_ids = list(dict.fromkeys(
            cid for ids in kept for cid in ids
            if cid not in held or (links and not held[cid][1])
        ))
        if detail_ids:
            batches, outcomes = phase(detail_ids, links)
            for row in _crawl_rows(outcomes):
                norm = _normalize_candidate_id(row.get('openalex_id'))
                if norm:
                    held[norm] = (row, links)
            quota_error = _crawl_failures(outcomes, 'detail')
            detail_quota = quota_error is not None
            if detail_quota:
                for index, batch in enumerate(batches):
                    ok, value = outcomes.get(index, (False, None))
                    if value is None or isinstance(value, OpenAlexRateLimitExceeded):
                        bare_ids.update(batch)

    if quota_error is not None:
        what = 'Expansion detail fetch stopped early' if detail_quota else 'Expansion stopped early'
        print(f"[OpenAlex WARN] {what}: {quota_error}")

    records = []
    for ids in kept:
        parent_records = []
        for cid in ids:
            entry = held.get(cid)
            if entry:
                parent_records.append((cid, entry[0]))
            elif cid in bare_ids:
                parent_records.append((cid, {'openalex_id': cid}))
        records.append(parent_records)
    return records, quota_error


def _upstream_level(pool, parents, level, max_depth, max_related, related_sort, mailto, rate_limiter, stop_event):
    """One upstream level: one citing list per parent; its rows are the details."""
    links = level + 1 < max_depth

    def citing(parent):
        def run():
            return _fetch_upstream_candidates(
                parent,
                rate_limiter=rate_limiter,
                mailto=mailto,
                max_related=max_related,
                related_sort=related_sort,
                with_rows=True,
                include_links=links,
                session=get_openalex_session(),
                stop_event=stop_event,
                billable=True,
            )
        return run

    outcomes = _run_crawl_requests(pool, [(index, citing(parent)) for index, parent in enumerate(parents)], stop_event)
    quota_error = _crawl_failures(outcomes, 'citing')
    if quota_error is not None:
        print(f"[OpenAlex WARN] Expansion stopped early: {quota_error}")

    records = []
    for index in range(len(parents)):
        ok, value = outcomes.get(index, (False, None))
        if ok:
            ids, rows = value
            by_id = _citing_metadata_from(rows)
        elif isinstance(value, OpenAlexRateLimitExceeded):
            ids = list(getattr(value, 'partial_candidate_ids', None) or [])
            by_id = _citing_metadata(value)
        else:
            ids, by_id = [], {}
        records.append([(cid, by_id[cid]) for cid in ids if cid in by_id])
    return records, quota_error


def _crawl_direction(
    base_items,
    max_depth,
    max_related,
    mailto,
    direction,
    all_items,
    global_ids,
    rate_limiter,
    related_sort=DEFAULT_RELATED_SORT,
):
    """Expand ``base_items`` level by level (D9); see _downstream_level and _upstream_level.

    After a level's requests its parents are applied in queue order, each parent's ids in kept
    order; new items are appended to ``all_items`` and make the next level. OpenAlex quota stops
    the crawl after the level it hit: what was fetched is kept.
    """
    if max_depth <= 0 or not base_items:
        return {'added': 0, 'processed': 0, 'matched': 0, 'quota_exhausted': False}

    local_seen = {_normalize_candidate_id(item.get('id')) for item in base_items if _normalize_candidate_id(item.get('id'))}
    processed = 0
    added = 0
    matched = 0
    quota_stop = False
    mailto = mailto or 'spott@wzb.eu'
    stop_event = _new_stop_event()
    held = {}
    level_items = list(base_items)
    level = 0

    pool = ThreadPoolExecutor(max_workers=_CRAWL_IN_FLIGHT)
    try:
        try:
            while level_items:
                processed += len(level_items)  # leaves past max_depth too: they make no request
                if level >= max_depth:
                    break
                if direction == 'downstream':
                    records, quota_error = _downstream_level(
                        pool, level_items, level, max_depth, max_related, related_sort, mailto, rate_limiter, stop_event, held,
                    )
                elif direction == 'upstream':
                    records, quota_error = _upstream_level(
                        pool, level_items, level, max_depth, max_related, related_sort, mailto, rate_limiter, stop_event,
                    )
                else:
                    break

                next_items = []
                for parent_records in records:
                    resolved = []
                    matched_norms = set()
                    for _candidate, record in parent_records:
                        item = _to_openalex_like(record)
                        norm = _normalize_candidate_id(item.get('id')) if item else None
                        if not norm or norm in matched_norms:
                            continue
                        matched_norms.add(norm)
                        resolved.append((norm, item))
                    matched += len(matched_norms)
                    for norm, item in resolved:
                        if norm in local_seen:
                            continue
                        local_seen.add(norm)
                        if norm not in global_ids:
                            global_ids.add(norm)
                            all_items.append(item)
                        next_items.append(item)
                        added += 1
                if quota_error is not None:
                    quota_stop = True
                    break
                level_items = next_items
                level += 1
        finally:
            # Every exit (normal, an error, SIGTERM's SystemExit mid-unwind) wakes the workers
            # waiting in the limiter or a backoff before the shutdown waits for them.
            stop_event.set()
    finally:
        stop_event.set()  # again: a SIGTERM may have cut the set above short
        pool.shutdown(wait=True, cancel_futures=True)

    return {
        'added': added,
        'processed': processed,
        'matched': matched,
        'quota_exhausted': quota_stop,
    }


def expand_references_recursive(
    base_items,
    related_depth_downstream,
    related_depth_upstream,
    max_related,
    mailto,
    include_downstream=True,
    include_upstream=False,
    related_sort=DEFAULT_RELATED_SORT,
):
    if not base_items:
        return base_items, {
            'added': 0,
            'processed': 0,
            'downstream_added': 0,
            'upstream_added': 0,
        }

    if related_depth_downstream <= 0 and related_depth_upstream <= 0:
        return base_items, {
            'added': 0,
            'processed': 0,
            'downstream_added': 0,
            'upstream_added': 0,
        }

    all_items = _dedupe_openalex_items(base_items)
    global_ids = {_normalize_candidate_id(item.get('id')) for item in all_items if _normalize_candidate_id(item.get('id'))}

    rate_limiter = get_global_rate_limiter()
    downstream_added = 0
    upstream_added = 0
    processed = 0
    added = 0
    quota_exhausted = False

    if include_downstream:
        downstream_stats = _crawl_direction(
            base_items=all_items,
            max_depth=related_depth_downstream,
            max_related=max_related,
            mailto=mailto,
            direction='downstream',
            all_items=all_items,
            global_ids=global_ids,
            rate_limiter=rate_limiter,
            related_sort=related_sort,
        )
        downstream_added += downstream_stats.get('matched', 0)
        added += downstream_stats.get('added', 0)
        processed += downstream_stats.get('processed', 0)
        quota_exhausted = bool(downstream_stats.get('quota_exhausted'))

    if include_upstream and not quota_exhausted:
        upstream_stats = _crawl_direction(
            base_items=all_items,
            max_depth=related_depth_upstream,
            max_related=max_related,
            mailto=mailto,
            direction='upstream',
            all_items=all_items,
            global_ids=global_ids,
            rate_limiter=rate_limiter,
            related_sort=related_sort,
        )
        upstream_added += upstream_stats.get('matched', 0)
        added += upstream_stats.get('added', 0)
        processed += upstream_stats.get('processed', 0)
        quota_exhausted = bool(upstream_stats.get('quota_exhausted'))

    stats = {
        'added': added,
        'processed': processed,
        'downstream_added': downstream_added,
        'upstream_added': upstream_added,
    }
    if quota_exhausted:
        stats['quota_exhausted'] = True
        stats['message'] = QUOTA_STOP_MESSAGE
    return all_items, stats


def _parse_seed_json(seed_json):
    if not seed_json:
        return []
    candidate = Path(seed_json)
    if candidate.exists() and candidate.is_file():
        data = json.loads(candidate.read_text(encoding='utf-8'))
    else:
        data = json.loads(seed_json)
    if isinstance(data, dict):
        if isinstance(data.get('seeds'), list):
            data = data['seeds']
        elif isinstance(data.get('items'), list):
            data = data['items']
        else:
            data = [data]
    if not isinstance(data, list):
        raise ValueError('seed_json must resolve to a JSON list or object with seeds/items.')
    return data


def _resolve_seed_item(seed_item, mailto=None):
    if isinstance(seed_item, dict):
        openalex_id = seed_item.get('openalex_id') or seed_item.get('id')
        doi = seed_item.get('doi')
        title = seed_item.get('title') or seed_item.get('query')
    else:
        token = str(seed_item).strip()
        openalex_id = token
        doi = token
        title = token

    work = fetch_work_by_openalex_id(openalex_id, mailto=mailto)
    if work:
        return work

    work = fetch_work_by_doi(doi, mailto=mailto)
    if work:
        return work

    if title:
        results = search_openalex(query=title, max_results=1, mailto=mailto, field='default')
        if results:
            return results[0]
    return None


def _render_results(records):
    results = []
    for record in records:
        authors = record.get('authors') or []
        results.append({
            'id': record.get('openalex_id') or record.get('doi') or record.get('title'),
            'openalex_id': record.get('openalex_id'),
            'doi': record.get('doi'),
            'title': record.get('title'),
            'year': record.get('year'),
            'authors': ', '.join(authors) if isinstance(authors, list) else authors,
            'type': record.get('type'),
        })
    return results


def _render_stored_results(db, run_id, limit):
    """Render the inline payload from the run's persisted rows.

    The unbounded path never keeps the fetched items in memory, so the rows the
    run already wrote are the only source for the inline preview.
    """
    records = []
    for row in db.fetch_search_results(run_id, limit):
        raw = row.get('raw_json')
        if isinstance(raw, dict):
            records.append(openalex_result_to_record(raw, run_id=run_id))
        else:
            records.append({
                'openalex_id': row.get('openalex_id'),
                'doi': row.get('doi'),
                'title': row.get('title'),
                'year': row.get('year'),
                'authors': [],
                'type': None,
            })
    return _render_results(records)


_progress_stream = sys.stdout


def _emit(event: dict) -> None:
    """Progress lines go to the real stdout; main() redirects sys.stdout while the DB works."""
    _progress_stream.write(json.dumps(event) + "\n")
    _progress_stream.flush()


def _inline_results_limit(cli_value):
    if cli_value is not None:
        return max(0, int(cli_value))
    try:
        return max(0, int(os.environ.get('RAG_FEEDER_SEARCH_INLINE_RESULTS', '1000')))
    except ValueError:
        return 1000


def _parse_topic_labels(raw, topics):
    """Display names for the seed label; falls back to the ids when absent or malformed."""
    labels = []
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                labels = [str(x).strip() for x in parsed if str(x).strip()]
        except (TypeError, ValueError):
            labels = []
    if len(labels) != len(topics):
        return list(topics)
    return labels


def _run_label(args, is_query_mode, topics, topic_labels):
    """What the seed row is called: the query, the topics, or the author."""
    if not is_query_mode:
        return '[seed-json]'
    query = (args.query or '').strip()
    topic_part = f"Topics: {', '.join(topic_labels)}" if topics else ''
    if query and topic_part:
        return f"{query} · {topic_part}"
    if query:
        return query
    if topic_part:
        return topic_part
    return args.author or '[filtered-search]'


def main():
    global _progress_stream
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--query')
    mode.add_argument('--seed-json', default=None)
    parser.add_argument('--db-path', required=True)
    parser.add_argument('--max-results', type=int, default=0,
                        help='Cap on base search results; 0 or negative means no cap.')
    parser.add_argument('--sort', default=None, choices=sorted(SORT_OPTIONS.keys()))
    parser.add_argument('--author', default=None)
    parser.add_argument('--year-from', type=int, default=None)
    parser.add_argument('--year-to', type=int, default=None)
    parser.add_argument('--field', default='default')
    parser.add_argument('--mailto', default=None)
    parser.add_argument('--enqueue', action='store_true')
    parser.add_argument('--corpus-id', type=int, default=None)
    parser.add_argument('--related-depth', type=int, default=DEFAULT_RELATED_DEPTH)
    parser.add_argument('--related-depth-downstream', type=int, default=None)
    parser.add_argument('--related-depth-upstream', type=int, default=None)
    parser.add_argument('--max-related', type=int, default=DEFAULT_MAX_RELATED)
    parser.add_argument(
        '--related-sort',
        default=DEFAULT_RELATED_SORT,
        choices=sorted(RELATED_SORT_OPTIONS.keys()),
        help='How related papers are ranked before the max-related cap is applied',
    )
    parser.add_argument(
        '--include-downstream',
        dest='include_downstream',
        action='store_true',
        default=DEFAULT_INCLUDE_DOWNSTREAM,
        help='Include downstream references (works cited by each work).',
    )
    parser.add_argument(
        '--no-include-downstream',
        dest='include_downstream',
        action='store_false',
        help='Disable downstream expansion.',
    )
    parser.add_argument(
        '--include-upstream',
        action='store_true',
        default=DEFAULT_INCLUDE_UPSTREAM,
        help='Include upstream works that cite each work.',
    )
    parser.add_argument('--topics', default=None,
                        help='Comma-separated OpenAlex topic ids (T10102,...) to filter on; a topic-only run needs no query text')
    parser.add_argument('--topic-labels', default=None, help='JSON list of display names matching --topics, for the seed label')
    parser.add_argument('--count-only', action='store_true')
    parser.add_argument('--inline-results-limit', type=int, default=None)
    args = parser.parse_args()

    if os.environ.get('RAG_FEEDER_STUB') == '1':
        print(json.dumps({'runId': 0, 'results': STUB_RESULTS, 'source': 'stub'}))
        return

    topics = normalize_topic_ids((args.topics or '').split(','))
    topic_labels = _parse_topic_labels(args.topic_labels, topics)

    if args.count_only:
        if args.query is None:
            print(json.dumps({'count': 0}))
            return
        count = count_openalex(query=args.query or '', year_from=args.year_from, year_to=args.year_to,
                               author=args.author, field=args.field, mailto=args.mailto, topics=topics)
        # None (unknown) stays null: the frontend then asks before starting (FE-55).
        print(json.dumps({'count': None if count is None else int(count),
                          'credits_per_page': search_credits_per_page(args.query)}))
        return

    db_path = Path(args.db_path)
    related_depth = max(0, int(args.related_depth or 0))
    related_depth_downstream = max(
        0,
        int(
            args.related_depth_downstream
            if args.related_depth_downstream is not None
            else args.related_depth or related_depth
        ),
    )
    related_depth_upstream = max(
        0,
        int(
            args.related_depth_upstream
            if args.related_depth_upstream is not None
            else args.related_depth or related_depth
        ),
    )
    max_related = max(1, int(args.max_related or 1))

    _progress_stream = sys.stdout
    with contextlib.redirect_stdout(io.StringIO()):
        db = DatabaseManager(db_path=db_path)
        is_query_mode = args.query is not None
        mode_label = 'query' if is_query_mode else 'seed'
        filters = {
            'mode': mode_label,
            'max_results': args.max_results,
            'sort': args.sort,
            'year_from': args.year_from,
            'year_to': args.year_to,
            'author': args.author,
            'topics': topics,
            'topic_labels': topic_labels,
            'field': args.field,
            'mailto': args.mailto,
            'related_depth': related_depth,
            'related_depth_downstream': related_depth_downstream,
            'related_depth_upstream': related_depth_upstream,
            'max_related': max_related,
            'related_sort': args.related_sort,
            'include_downstream': args.include_downstream,
            'include_upstream': args.include_upstream,
        }
        run_query_label = _run_label(args, is_query_mode, topics, topic_labels)
        run_id = db.create_search_run(query=run_query_label, filters=filters, status='running')
        _emit({'event': 'run_created', 'runId': run_id})

        state = {'fetched': 0, 'expected': None}

        def persist(items, meta):
            # Per-run dedupe lives in the store (add_search_results skips ids
            # already inserted for this run), so memory stays flat on big runs.
            records = [openalex_result_to_record(item, run_id=run_id) for item in _dedupe_openalex_items(items)]
            inserted = db.add_search_results(run_id, [
                {'openalex_id': r.get('openalex_id'), 'doi': r.get('doi'), 'title': r.get('title'),
                 'year': r.get('year'), 'raw_json': r.get('openalex_json')}
                for r in records
            ]) if records else 0
            state['fetched'] += int(inserted or 0)
            if state['expected'] is None and meta and meta.get('count') is not None:
                cap = effective_max_results(args.max_results)
                state['expected'] = min(int(meta['count']), cap) if cap else int(meta['count'])
            db.update_search_run_progress(run_id, state['fetched'], state['expected'])
            _emit({'event': 'progress', 'fetched': state['fetched'], 'expected': state['expected']})

        def on_sigterm(signum, frame):
            _TERMINATING.set()  # lock-free: no expansion request is admitted after the cancel
            db.finish_search_run(run_id, 'cancelled')
            db.close_connection()
            sys.exit(0)

        signal.signal(signal.SIGTERM, on_sigterm)

        # Expansion and enqueue are the only consumers of the fetched items; without
        # them an unbounded run must not hold millions of works in memory.
        expansion_enabled = (
            (args.include_downstream and related_depth_downstream >= 1)
            or (args.include_upstream and related_depth_upstream >= 1)
        )
        needs_items = bool(expansion_enabled or args.enqueue)

        try:
            if is_query_mode:
                base_items = search_openalex(
                    query=args.query or '', max_results=effective_max_results(args.max_results),
                    year_from=args.year_from, year_to=args.year_to, author=args.author,
                    field=args.field, mailto=args.mailto, sort=args.sort, on_page=persist,
                    accumulate=needs_items, topics=topics,
                )
            else:
                seeds = _parse_seed_json(args.seed_json)
                base_items = [w for w in (_resolve_seed_item(s, mailto=args.mailto) for s in seeds) if w]
                persist(base_items, {'count': len(base_items)})

            all_items, expansion_stats = expand_references_recursive(
                base_items, related_depth_downstream=related_depth_downstream,
                related_depth_upstream=related_depth_upstream, max_related=max_related,
                mailto=args.mailto, include_downstream=args.include_downstream,
                include_upstream=args.include_upstream, related_sort=args.related_sort,
            )
            # Expansion results are new items beyond the base set: persist the delta.
            base_ids = {_normalize_candidate_id(i.get('id')) for i in base_items}
            extra = [i for i in all_items if _normalize_candidate_id(i.get('id')) not in base_ids]
            if extra:
                state['expected'] = (state['expected'] or 0) + len(extra)
                persist(extra, None)

            limit = _inline_results_limit(args.inline_results_limit)
            truncated = state['fetched'] > limit
            if needs_items:
                records = [openalex_result_to_record(item, run_id=run_id) for item in _dedupe_openalex_items(all_items)]
                records = dedupe_results(records)
                if args.enqueue:
                    for record in records:
                        db.add_entry_to_download_queue(record, corpus_id=args.corpus_id)
                inline_results = [] if truncated else _render_results(records)
            else:
                inline_results = [] if truncated else _render_stored_results(db, run_id, limit)
            # A quota stop keeps the run 'done' (its results are real) with the stop as its note.
            quota_note = expansion_stats.get('message') if expansion_stats.get('quota_exhausted') else None
            db.finish_search_run(run_id, 'done', error=quota_note)
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
        except SystemExit:
            raise
        except Exception as exc:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            db.finish_search_run(run_id, 'failed', error=redact_openalex_key(exc)[:500])
            db.close_connection()
            raise
        db.close_connection()

    payload = {
        'runId': run_id,
        'results': inline_results,
        'source': 'openalex',
        'mode': mode_label,
        'expansion': expansion_stats,
        'fetched_count': state['fetched'],
        'truncated_results': truncated,
    }
    if expansion_stats.get('quota_exhausted'):
        payload['quota_exhausted'] = True
        payload['message'] = expansion_stats.get('message') or QUOTA_STOP_MESSAGE
    print(json.dumps(payload))


def run_cli():
    """Entry point: an uncaught error is printed to stderr (exit 1) with any api_key dropped."""
    try:
        main()
    except Exception:  # noqa: BLE001 - every error path goes through the redaction
        sys.stderr.write(redact_openalex_key(traceback.format_exc()))
        sys.stderr.flush()
        sys.exit(1)


if __name__ == '__main__':
    run_cli()
