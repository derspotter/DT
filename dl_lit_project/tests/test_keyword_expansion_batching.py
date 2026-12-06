"""Keyword expansion: level batches, one refilled pool of 8 and a shared quota stop (D9, PY-07).

No test reaches the network: the OpenAlex session is a recorder answering from a dict of fake
works, and the rate limiter is a fake that never waits.
"""
import importlib.util
import json
import signal
import sys
import threading
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

import pytest
import requests

from dl_lit import OpenAlexScraper, utils
from dl_lit.utils import FetchResult, OpenAlexRateLimitExceeded

SCRIPT = Path(__file__).resolve().parents[2] / "backend" / "scripts" / "keyword_search.py"
RANK_SELECT = "id,cited_by_count,publication_date"
GATE_TIMEOUT = 10


def _load(monkeypatch):
    monkeypatch.syspath_prepend(str(SCRIPT.parent))
    spec = importlib.util.spec_from_file_location("keyword_search_batching_test", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _url(wid):
    return f"https://openalex.org/{wid}"


def _work(wid, *, refs=(), cited=0, date="2000-01-01"):
    return {
        "id": _url(wid),
        "display_name": f"title {wid}",
        "authorships": [],
        "publication_year": int(date[:4]),
        "publication_date": date,
        "cited_by_count": cited,
        "referenced_works_count": len(refs),
        "referenced_works": [_url(r) for r in refs],
    }


class _Resp:
    def __init__(self, status=200, payload=None, headers=None):
        self.status_code = status
        self._payload = payload if payload is not None else {"results": [], "meta": {}}
        self.headers = headers or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error", response=self)


def _quota_429():
    # A daily-budget answer: the reset is far beyond the wait cap.
    return _Resp(429, headers={"X-RateLimit-Limit": "100000", "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "36000"})


class _Call:
    def __init__(self, url, query, kwargs):
        self.url = url
        self.query = query
        self.kwargs = kwargs
        filt = query.get("filter", "")
        self.ids = filt[len("openalex_id:"):].split("|") if filt.startswith("openalex_id:") else []
        self.cites = filt[len("cites:"):] if filt.startswith("cites:") else None
        if self.cites is not None:
            self.kind = "cites"
        elif query.get("select") == RANK_SELECT:
            self.kind = "rank"
        else:
            self.kind = "detail"


class _Recorder:
    """The OpenAlex session: records every get and answers from ``works`` / ``citing``."""

    def __init__(self, works=None, citing=None, handler=None):
        self.works = works or {}
        self.citing = citing or {}
        self.handler = handler
        self.calls = []
        self.lock = threading.Lock()

    def get(self, url, headers=None, params=None, timeout=None, **kwargs):
        query = dict(parse_qsl(urlsplit(url).query))
        query.update({k: str(v) for k, v in (params or {}).items()})
        call = _Call(url, query, kwargs)
        with self.lock:
            self.calls.append(call)
        if self.handler is not None:
            answer = self.handler(call)
            if answer is not None:
                return answer
        return self.answer(call)

    def answer(self, call):
        if call.cites is not None:
            rows = list(self.citing.get(call.cites, []))
        else:
            rows = [self.works[i] for i in call.ids if i in self.works]
        per_page = int(call.query.get("per-page", "25"))
        return _Resp(200, {"results": rows[:per_page], "meta": {}})

    def of(self, kind):
        return [c for c in self.calls if c.kind == kind]


class _Limiter:
    """Never waits; keeps the billable block an answer imposes (no decay)."""

    def __init__(self, on_wait=None):
        self.blocks = {}
        self.on_wait = on_wait

    def wait_if_needed(self, service, units=1, stop_event=None):
        if self.on_wait is not None:
            self.on_wait()
        return True

    def impose_block(self, service, seconds):
        self.blocks[service] = max(seconds, self.blocks.get(service, 0))

    def remaining_block_seconds(self, service):
        return self.blocks.get(service, 0.0)


@pytest.fixture(autouse=True)
def _offline(monkeypatch, tmp_path):
    def no_network(*args, **kwargs):
        raise AssertionError("a test tried to reach the network")

    monkeypatch.setattr(requests.sessions.Session, "request", no_network)  # requests.get goes through it too
    monkeypatch.setenv("OPENALEX_API_KEY", "test-key")
    monkeypatch.setenv("RAG_FEEDER_OPENALEX_QUOTA_PATH", str(tmp_path / "quota.json"))
    sleeps = []
    monkeypatch.setattr(utils.time, "sleep", lambda seconds: sleeps.append(seconds))
    return sleeps


def _setup(monkeypatch, recorder):
    mod = _load(monkeypatch)
    monkeypatch.setattr(mod, "get_openalex_session", lambda: recorder)
    return mod


class _FirstSetter(threading.Event):
    """Remembers whether the first set() came from a worker thread (the request that saw quota)
    or from the coordinator; the crawl also sets its event on every exit."""

    first_by_worker = None

    def set(self):
        if self.first_by_worker is None:
            self.first_by_worker = threading.current_thread() is not threading.main_thread()
        super().set()


def _capture_event(monkeypatch, mod, factory=threading.Event):
    captured = []

    def make():
        event = factory()
        captured.append(event)
        return event

    monkeypatch.setattr(mod, "_new_stop_event", make)
    return captured


def _crawl(mod, base, depth, max_related, direction, limiter=None, sort="most_cited", mailto=None):
    all_items = list(base)
    global_ids = {mod._normalize_candidate_id(i["id"]) for i in base}
    stats = mod._crawl_direction(
        base, depth, max_related, mailto, direction, all_items, global_ids, limiter or _Limiter(), related_sort=sort,
    )
    return stats, all_items


def _ids(items):
    return [mod_id.rsplit("/", 1)[-1] for mod_id in (i["id"] for i in items)]


def _expected_rank(mod, monkeypatch, works, refs, sort, cap):
    """What _rank_candidate_ids keeps for the same metrics."""
    def fake_get(params, mailto=None, retries=3):
        ids = params["filter"][len("openalex_id:"):].split("|")
        return {"results": [works[i] for i in ids if i in works]}

    with monkeypatch.context() as m:
        m.setattr(mod, "_openalex_get", fake_get)
        return mod._rank_candidate_ids(refs, sort, cap, None)


def _three_parents():
    # 150 unique candidates: 1-60, 46-105, 91-150; cited_by_count with ties.
    works = {f"W{i}": _work(f"W{i}", cited=(i * 37) % 23) for i in range(1, 151)}
    refs = {
        "W1001": [f"W{i}" for i in range(1, 61)],
        "W1002": [f"W{i}" for i in range(46, 106)],
        "W1003": [f"W{i}" for i in range(91, 151)],
    }
    base = [_work(p, refs=r) for p, r in refs.items()]
    return works, refs, base


# --- downstream: refresh → rank → detail ------------------------------------------------------

def test_oversized_parents_get_two_rank_requests_and_one_detail_request_for_kept_ids(monkeypatch):
    works, refs, base = _three_parents()
    recorder = _Recorder(works)
    mod = _setup(monkeypatch, recorder)
    stats, all_items = _crawl(mod, base, 1, 30, "downstream")

    rank, detail = recorder.of("rank"), recorder.of("detail")
    assert len(recorder.calls) == 3 and len(rank) == 2 and len(detail) == 1  # on 5260a9e: 9
    for call in rank + detail:
        assert call.query["per-page"] == str(len(call.ids))
        assert call.kwargs.get("allow_redirects") is False
    rank_ids = [i for c in rank for i in c.ids]
    assert len(rank_ids) == len(set(rank_ids)) == 150

    kept = {p: _expected_rank(mod, monkeypatch, works, r, "most_cited", 30) for p, r in refs.items()}
    kept_union = list(dict.fromkeys(i for p in refs for i in kept[p]))
    assert len(detail[0].ids) == len(set(detail[0].ids)) <= 90
    assert set(detail[0].ids) == set(kept_union)  # no dropped candidate is detailed

    assert _ids(all_items[3:]) == kept_union  # parents in queue order, each in ranked order
    assert stats["matched"] == 90 and stats["added"] == len(kept_union)
    assert stats["processed"] == 3 + len(kept_union) and stats["quota_exhausted"] is False
    assert all_items[3]["display_name"] == f"title {kept_union[0]}"


def test_parent_at_or_under_the_cap_gets_no_rank_request_and_keeps_its_order(monkeypatch):
    works, refs, base = _three_parents()
    small = [f"W{i}" for i in range(209, 199, -1)]  # 10 candidates, not sorted
    works.update({w: _work(w, cited=500) for w in small})
    base.append(_work("W1004", refs=small))
    recorder = _Recorder(works)
    mod = _setup(monkeypatch, recorder)
    _, all_items = _crawl(mod, base, 1, 30, "downstream")

    assert not any(w in c.ids for c in recorder.of("rank") for w in small)
    assert len(recorder.of("detail")) == 1 and set(small) <= set(recorder.of("detail")[0].ids)
    assert _ids(all_items)[-10:] == small


def test_newest_ranks_by_publication_date(monkeypatch):
    refs = ["W1", "W2", "W3", "W4", "W5"]
    dates = {"W1": "2001-05-01", "W2": "2019-01-01", "W3": "2010-01-01", "W4": "2020-06-30", "W5": "1999-01-01"}
    works = {w: _work(w, cited=100 - int(w[1:]), date=dates[w]) for w in refs}
    recorder = _Recorder(works)
    mod = _setup(monkeypatch, recorder)
    _, all_items = _crawl(mod, [_work("W1000", refs=refs)], 1, 2, "downstream", sort="newest")

    assert _ids(all_items[1:]) == ["W4", "W2"]
    assert _ids(all_items[1:]) == _expected_rank(mod, monkeypatch, works, refs, "newest", 2)


def test_parents_without_referenced_works_share_one_refresh_request(monkeypatch):
    works = {
        "W1001": _work("W1001", refs=["W1", "W2"]),
        "W1002": _work("W1002", refs=["W3"]),
        "W1": _work("W1"), "W2": _work("W2"), "W3": _work("W3"),
    }
    recorder = _Recorder(works)
    mod = _setup(monkeypatch, recorder)
    base = [{"id": _url("W1001"), "display_name": "a"}, {"id": _url("W1002"), "display_name": "b"}]
    stats, all_items = _crawl(mod, base, 1, 10, "downstream")

    refresh = [c for c in recorder.calls if set(c.ids) & {"W1001", "W1002"}]
    assert len(refresh) == 1 and refresh[0].ids == ["W1001", "W1002"]  # on 5260a9e: two
    assert "referenced_works" in refresh[0].query["select"].split(",")
    assert _ids(all_items[2:]) == ["W1", "W2", "W3"]
    assert len(recorder.calls) == 2 and stats["matched"] == 3


def test_processed_counts_the_leaves_at_depth_two(monkeypatch):
    works = {
        "W10": _work("W10", refs=["W11", "W12"]),
        "W11": _work("W11", refs=["W13", "W14"]),
        "W12": _work("W12"),
        "W13": _work("W13"), "W14": _work("W14"),
    }
    recorder = _Recorder(works)
    mod = _setup(monkeypatch, recorder)
    stats, all_items = _crawl(mod, [works["W10"]], 2, 10, "downstream")

    assert _ids(all_items) == ["W10", "W11", "W12", "W13", "W14"]
    assert stats["processed"] == 5 and stats["added"] == 4
    level0, refresh, level1 = recorder.calls
    assert level0.ids == ["W11", "W12"] and "referenced_works" in level0.query["select"].split(",")
    assert refresh.ids == ["W12"]  # no referenced_works: refreshed, as today
    assert level1.ids == ["W13", "W14"] and "referenced_works" not in level1.query["select"].split(",")


# --- upstream: one citing list per parent, its rows are the details ---------------------------

def _citing_row(wid, cited=7):
    return {"id": wid, "display_name": f"citing {wid}", "authorships": [], "cited_by_count": cited, "publication_year": 2020}


def test_upstream_makes_one_citing_request_per_parent_and_no_detail_request(monkeypatch):
    citing = {
        "W1": [_citing_row(_url(f"W{i}"), cited=i) for i in range(20, 25)],
        "W2": [_citing_row("W5", cited=55), _citing_row(_url("W5"), cited=1), _citing_row(_url("W6"))],
    }
    recorder = _Recorder(citing=citing)
    mod = _setup(monkeypatch, recorder)
    base = [_work("W1"), _work("W2")]
    stats, all_items = _crawl(mod, base, 1, 3, "upstream")

    assert len(recorder.of("cites")) == 2 and recorder.of("detail") == [] and recorder.of("rank") == []
    for call in recorder.calls:
        assert call.query["sort"] == "cited_by_count:desc"
        assert call.kwargs.get("allow_redirects") is False
        assert "cited_by_count" in call.query["select"]
    # W1 capped at max_related=3; W5 and https://openalex.org/W5 give one item (first wins).
    assert _ids(all_items[2:]) == ["W20", "W21", "W22", "W5", "W6"]
    assert [i["cited_by_count"] for i in all_items[2:]] == [20, 21, 22, 55, 7]
    assert stats["matched"] == 5 and stats["added"] == 5


def test_upstream_crossref_url_is_replaced_and_redirects_are_not_followed(monkeypatch):
    def handler(call):
        if call.cites == "W8":
            return _Resp(301, headers={"Location": "https://elsewhere.example/works"})
        if call.cites == "W9":
            return _Resp(200, {"results": [_citing_row("W90")], "meta": {"next_page": "https://evil.example/works?page=2"}})
        return None

    recorder = _Recorder(citing={"W7": [_citing_row("W70")]}, handler=handler)
    mod = _setup(monkeypatch, recorder)
    base = [
        {**_work("W7"), "cited_by_api_url": "https://api.crossref.org/works/10.1/x"},
        _work("W8"),
        _work("W9"),
    ]
    stats, all_items = _crawl(mod, base, 1, 10, "upstream")

    assert sorted(c.cites for c in recorder.calls) == ["W7", "W8", "W9"]  # no follow-up request
    assert all(urlsplit(c.url).netloc == "api.openalex.org" for c in recorder.calls)
    assert all(c.kwargs.get("allow_redirects") is False for c in recorder.calls)
    assert _ids(all_items[3:]) == ["W70", "W90"] and stats["quota_exhausted"] is False


# --- the pool: at most 8 in flight, a shared stop ---------------------------------------------

def _count_submissions(monkeypatch, mod, events=None):
    """Records, per executor submission, whether the crawl's own stop flag was already set."""
    submitted = []

    class CountingPool(mod.ThreadPoolExecutor):
        def submit(self, fn, *args, **kwargs):
            submitted.append(bool(events) and threading.Event.is_set(events[0]))
            return super().submit(fn, *args, **kwargs)

    monkeypatch.setattr(mod, "ThreadPoolExecutor", CountingPool)
    return submitted


class _Admitted:
    """Counts the requests inside ``get``; ``all_in`` is set once ``n`` of them are."""

    def __init__(self, n):
        self.n = n
        self.count = 0
        self.lock = threading.Lock()
        self.all_in = threading.Event()

    def enter(self):
        with self.lock:
            self.count += 1
            if self.count == self.n:
                self.all_in.set()


def _twenty_parents():
    works, base = {}, []
    for p in range(20):
        refs = [f"W{p * 100 + i}" for i in range(1, 101)]
        works.update({r: _work(r) for r in refs})
        base.append(_work(f"W{90000 + p}", refs=refs))
    return works, base


def test_at_most_eight_requests_are_in_flight(monkeypatch):
    works, base = _twenty_parents()
    lock = threading.Lock()
    state = {"now": 0, "max": 0}
    full = threading.Event()

    def handler(call):
        with lock:
            state["now"] += 1
            state["max"] = max(state["max"], state["now"])
            if state["now"] == 8:
                full.set()
        full.wait(GATE_TIMEOUT)
        with lock:
            state["now"] -= 1
        return None

    recorder = _Recorder(works, handler=handler)
    mod = _setup(monkeypatch, recorder)
    waited = []
    real_wait = mod.wait
    monkeypatch.setattr(mod, "wait", lambda fs, **kw: waited.append(len(fs)) or real_wait(fs, **kw))
    stats, all_items = _crawl(mod, base, 1, 100, "downstream")

    assert len(recorder.of("detail")) == 20 and len(all_items) == 20 + 2000
    assert full.is_set() and state["max"] == 8
    assert max(waited) == 8


def test_quota_on_the_third_of_twenty_detail_batches_stops_submissions_and_keeps_partials(monkeypatch, _offline):
    works, base = _twenty_parents()
    recorder = _Recorder(works)
    mod = _setup(monkeypatch, recorder)
    events = _capture_event(monkeypatch, mod, _FirstSetter)
    others = _Admitted(7)

    def handler(call):
        if call.ids[0] == "W201":  # the third batch, once the other 7 in flight are admitted
            others.all_in.wait(GATE_TIMEOUT)
            return _quota_429()
        others.enter()
        events[0].wait(GATE_TIMEOUT)  # the others answer only after the stop is set
        return None

    recorder.handler = handler
    stats, all_items = _crawl(mod, base, 2, 100, "downstream")

    assert stats["quota_exhausted"] is True and events[0].first_by_worker is True
    assert len(recorder.calls) == 8  # the 8 in flight; nothing submitted after the quota
    first = sorted(int(c.ids[0][1:]) // 100 for c in recorder.calls)
    assert first == list(range(8))
    assert _offline == []  # the billable daily-budget 429 never sleeps
    # Every candidate is kept: rows from the 7 answered batches, bare ids for the rest.
    assert len(all_items) == 20 + 2000
    titled = {i["id"].rsplit("/", 1)[-1] for i in all_items[20:] if i["display_name"]}
    answered = {f"W{p * 100 + i}" for p in (0, 1, 3, 4, 5, 6, 7) for i in range(1, 101)}
    assert titled == answered
    assert stats["processed"] == 20  # no next level


def test_a_daily_budget_429_on_a_detail_batch_raises_without_sleeping(monkeypatch, _offline):
    works = {w: _work(w) for w in ("W1", "W2")}
    recorder = _Recorder(works, handler=lambda call: _quota_429())
    mod = _setup(monkeypatch, recorder)
    events = _capture_event(monkeypatch, mod, _FirstSetter)
    stats, all_items = _crawl(mod, [_work("W100", refs=["W1", "W2"])], 2, 10, "downstream")

    assert stats["quota_exhausted"] is True and events[0].first_by_worker is True
    assert len(recorder.calls) == 1 and _offline == []
    assert [(i["id"], i["display_name"]) for i in all_items[1:]] == [(_url("W1"), None), (_url("W2"), None)]


def test_a_worker_held_in_the_limiter_sends_nothing_after_another_hits_quota(monkeypatch):
    works = {f"W{i}": _work(f"W{i}") for i in range(1, 201)}
    recorder = _Recorder(works, handler=lambda call: _quota_429())
    mod = _setup(monkeypatch, recorder)
    set_by = []

    class RecordingEvent(threading.Event):
        def set(self):
            if not self.is_set():
                set_by.append(threading.current_thread() is threading.main_thread())
            super().set()

    events = _capture_event(monkeypatch, mod, RecordingEvent)
    held = threading.Lock()
    first = []

    def on_wait():
        with held:
            is_first = not first
            first.append(1)
        if is_first:
            events[0].wait(GATE_TIMEOUT)  # held until the other request has hit the quota

    raised = []
    real_batch = mod.fetch_work_details_batch

    def batch(*args, **kwargs):
        try:
            return real_batch(*args, **kwargs)
        except OpenAlexRateLimitExceeded as exc:
            raised.append(exc)
            raise

    monkeypatch.setattr(mod, "fetch_work_details_batch", batch)
    stats, _ = _crawl(mod, [_work("W1000", refs=list(works))], 1, 0, "downstream", limiter=_Limiter(on_wait))

    assert len(first) == 2 and len(recorder.calls) == 1  # the held worker made no http.get
    assert len(raised) == 2 and stats["quota_exhausted"] is True
    assert set_by == [False]  # the failing worker set it, before the crawl saw its future


def test_a_worker_that_set_the_stop_before_its_future_completed_blocks_the_refill(monkeypatch):
    works, base = _twenty_parents()
    recorder = _Recorder(works)
    mod = _setup(monkeypatch, recorder)
    worker_set = threading.Event()
    release = threading.Event()
    seen = []

    class HoldEvent(threading.Event):
        def set(self):
            super().set()
            if threading.current_thread() is not threading.main_thread():
                worker_set.set()
                release.wait(GATE_TIMEOUT)  # the worker's future is not complete yet

        def is_set(self):
            value = super().is_set()
            if value and threading.current_thread() is threading.main_thread() and not release.is_set():
                seen.append("held")
                release.set()
            return value

    hold_events = _capture_event(monkeypatch, mod, HoldEvent)
    submitted = _count_submissions(monkeypatch, mod, hold_events)
    others = _Admitted(7)

    def handler(call):
        if call.ids[0] == "W201":
            others.all_in.wait(GATE_TIMEOUT)
            return _quota_429()
        others.enter()
        worker_set.wait(GATE_TIMEOUT)  # answer once the stop is set, while its setter is held
        return None

    recorder.handler = handler
    stats, _ = _crawl(mod, base, 1, 100, "downstream")

    assert seen == ["held"]  # the coordinator, woken by another future, saw the set event
    # No HTTP admission after the stop. By ruling, the check-then-submit window is a residual: at
    # most one future may be submitted after the stop, and it exits at its worker check.
    assert submitted.count(True) <= 1 and submitted.count(False) == 8
    assert len(recorder.calls) == 8 and stats["quota_exhausted"] is True


def test_quota_stops_a_multipage_citing_fetch_and_a_pending_retry(monkeypatch, _offline):
    recorder = _Recorder()
    mod = _setup(monkeypatch, recorder)
    events = _capture_event(monkeypatch, mod)
    page_held = threading.Event()
    backoff_held = threading.Event()
    backoffs = []

    def pause(seconds, stop_event=None):
        backoffs.append(seconds)
        backoff_held.set()
        return stop_event.wait(GATE_TIMEOUT)  # the stop-aware backoff, held until the stop

    monkeypatch.setattr(utils, "_pause", pause)

    def handler(call):
        if call.cites == "W1":
            page_held.set()
            events[0].wait(GATE_TIMEOUT)  # page 1 answers once another request hit the quota
            return _Resp(200, {
                "results": [_citing_row("W11"), _citing_row("W12")],
                "meta": {"next_page": "https://api.openalex.org/works?filter=cites:W1&page=2"},
            })
        if call.cites == "W2":
            # The quota answer comes only once W1's first page and W3's backoff are both held.
            assert page_held.wait(GATE_TIMEOUT) and backoff_held.wait(GATE_TIMEOUT)
            return _quota_429()
        if call.cites == "W3":
            return _Resp(503)
        return None

    recorder.handler = handler
    stats, all_items = _crawl(mod, [_work("W1"), _work("W2"), _work("W3")], 2, 100, "upstream")

    assert stats["quota_exhausted"] is True
    assert not any(c.query.get("page") == "2" for c in recorder.calls)  # page 2 never requested
    assert [c.cites for c in recorder.calls].count("W3") == 1  # the 503 got no second attempt
    assert backoffs == [1] and _offline == []
    assert _ids(all_items[3:]) == ["W11", "W12"]  # page 1's rows are kept


# --- ordinary failures and the rank phase ------------------------------------------------------

def test_a_detail_batch_answered_with_a_redirect_loses_only_its_ids(monkeypatch):
    works = {f"W{i}": _work(f"W{i}") for i in range(1, 201)}

    def handler(call):
        if call.ids and call.ids[0] == "W1":
            return _Resp(302, headers={"Location": "https://elsewhere.example/x"})
        return None

    recorder = _Recorder(works, handler=handler)
    mod = _setup(monkeypatch, recorder)
    stats, all_items = _crawl(mod, [_work("W1000", refs=list(works))], 1, 0, "downstream")

    assert len(recorder.calls) == 2 and all(c.kwargs.get("allow_redirects") is False for c in recorder.calls)
    assert _ids(all_items[1:]) == [f"W{i}" for i in range(101, 201)]
    assert stats["quota_exhausted"] is False and stats["matched"] == 100


def test_a_rank_phase_quota_stops_before_the_detail_phase(monkeypatch):
    works = {f"W{i}": _work(f"W{i}", cited=i) for i in range(1, 151)}

    def handler(call):
        return _quota_429() if call.kind == "rank" and call.ids[0] == "W1" else None

    recorder = _Recorder(works, handler=handler)
    mod = _setup(monkeypatch, recorder)
    stats, all_items = _crawl(mod, [_work("W1000", refs=list(works))], 2, 30, "downstream")

    assert stats["quota_exhausted"] is True
    assert recorder.of("detail") == [] and 1 <= len(recorder.of("rank")) <= 2
    # No candidate row came back: nothing is added and nothing counts as matched.
    assert all_items[1:] == [] and stats["matched"] == 0 and stats["added"] == 0


def test_failed_rank_batches_leave_ids_unranked_and_the_detail_phase_runs(monkeypatch, _offline):
    works = {f"W{i}": _work(f"W{i}", cited=i) for i in range(1, 151)}
    backoffs = []
    monkeypatch.setattr(utils, "_pause", lambda seconds, stop_event=None: backoffs.append(seconds) or False)

    def handler(call):
        if call.kind == "rank":
            if call.ids[0] == "W1":
                return _Resp(503)
            return _Resp(301, headers={"Location": "https://elsewhere.example/x"})
        return None

    recorder = _Recorder(works, handler=handler)
    mod = _setup(monkeypatch, recorder)
    stats, all_items = _crawl(mod, [_work("W1000", refs=list(works))], 1, 30, "downstream")

    rank = recorder.of("rank")
    assert [c.ids[0] for c in rank].count("W1") == 3 and [c.ids[0] for c in rank].count("W101") == 1
    assert backoffs == [1, 2]  # the 503 retries back off through the stop-aware pause
    assert len(recorder.of("detail")) == 1 and recorder.of("detail")[0].ids == [f"W{i}" for i in range(1, 31)]
    assert _ids(all_items[1:]) == [f"W{i}" for i in range(1, 31)]
    assert stats["quota_exhausted"] is False


# --- the legacy helpers keep their shapes ------------------------------------------------------

def test_fetch_upstream_candidates_without_rows_returns_a_plain_list(monkeypatch):
    mod = _load(monkeypatch)
    sent = []

    def fake_fetch(url, rate_limiter, **kwargs):
        sent.append(kwargs)
        return FetchResult([{"openalex_id": _url("W5")}, {"openalex_id": "W6"}, {"openalex_id": _url("W5")}])

    monkeypatch.setattr(mod, "fetch_citing_work_ids", fake_fetch)
    work = _work("W1")
    assert mod._fetch_upstream_candidates(work, None, None, 5) == ["W5", "W6", "W5"]
    assert mod._collect_candidate_ids(work, 5, None, None, direction="upstream") == ([], ["W5", "W6"])
    assert all(set(k) == {"mailto", "max_citations", "raise_on_quota"} for k in sent)


# --- fix round 1 ---------------------------------------------------------------------------------

def test_a_refresh_quota_adds_no_titleless_results(monkeypatch):
    works = {"W1": _work("W1"), "W2": _work("W2")}

    def handler(call):
        return _quota_429() if "W1001" in call.ids else None

    recorder = _Recorder(works, handler=handler)
    mod = _setup(monkeypatch, recorder)
    base = [{"id": _url("W1001"), "display_name": "no refs"}, _work("W1002", refs=["W1", "W2"])]
    stats, all_items = _crawl(mod, base, 2, 10, "downstream")

    assert stats["quota_exhausted"] is True and len(recorder.calls) == 1  # no rank or detail phase
    assert all_items[2:] == [] and stats["matched"] == 0 and stats["added"] == 0


def test_an_ordinary_failed_batch_stays_unadded_when_a_sibling_hits_quota(monkeypatch):
    works = {f"W{i}": _work(f"W{i}") for i in range(1, 301)}
    answered = _Admitted(2)

    def handler(call):
        if call.ids[0] == "W101":  # quota, once the redirect batch and the good batch have answered
            assert answered.all_in.wait(GATE_TIMEOUT)
            return _quota_429()
        answered.enter()
        if call.ids[0] == "W1":
            return _Resp(302, headers={"Location": "https://elsewhere.example/x"})
        return None

    recorder = _Recorder(works, handler=handler)
    mod = _setup(monkeypatch, recorder)
    stats, all_items = _crawl(mod, [_work("W1000", refs=list(works))], 1, 0, "downstream")

    assert stats["quota_exhausted"] is True and len(recorder.calls) == 3
    ids = _ids(all_items[1:])
    assert ids == [f"W{i}" for i in range(101, 301)]  # the redirect batch's ids are not added
    assert all(i["display_name"] is None for i in all_items[1:101])  # the quota batch: bare ids
    assert all(i["display_name"] for i in all_items[101:])


def test_mailto_is_an_encoded_parameter_never_part_of_the_url(monkeypatch):
    mailto = "me@example.org&select=id&per-page=200&x=1"
    works = {w: _work(w, cited=int(w[1:])) for w in ("W1", "W2", "W3")}
    recorder = _Recorder(works, citing={"W9": [_citing_row("W90")]})
    mod = _setup(monkeypatch, recorder)
    _crawl(mod, [_work("W100", refs=["W1", "W2", "W3"])], 1, 2, "downstream", mailto=mailto)  # rank + detail
    _crawl(mod, [_work("W9")], 1, 2, "upstream", mailto=mailto)

    assert {c.kind for c in recorder.calls} == {"rank", "detail", "cites"}
    for call in recorder.calls:
        assert "mailto" not in urlsplit(call.url).query and "x" not in call.query
        assert call.query["mailto"] == mailto
        assert call.query["per-page"] != "200" and call.query["select"] != "id"


def test_the_limiter_wait_ends_as_soon_as_the_stop_event_is_set(monkeypatch, _offline):
    limiter = utils.ServiceRateLimiter({"default": {"limit": 1000, "window": 1}, "openalex": {"limit": 1000, "window": 1}})
    limiter.impose_block("openalex", 3600)  # a long Retry-After block from another answer
    waits = []
    waiting = threading.Event()

    class WatchedEvent(threading.Event):
        def wait(self, timeout=None):
            waits.append(timeout)
            waiting.set()
            return super().wait(timeout)

    stop = WatchedEvent()
    recorder = _Recorder({"W1": _work("W1")})
    raised = []

    def worker():
        try:
            OpenAlexScraper.fetch_work_details_batch(
                ["W1"], limiter, include_links=False, mailto="m@example.org", session=recorder,
                stop_event=stop, billable=True, allow_redirects=False,
            )
        except OpenAlexRateLimitExceeded as exc:
            raised.append(exc)

    thread = threading.Thread(target=worker)
    thread.start()
    assert waiting.wait(GATE_TIMEOUT)  # held in the limiter, on the stop event
    stop.set()  # another request hit the quota
    thread.join(GATE_TIMEOUT)

    assert not thread.is_alive() and len(raised) == 1
    assert recorder.calls == [] and _offline == []  # no request, and no plain sleep
    assert len(waits) == 1 and waits[0] > 3000  # it waited on the event for the block, not a sleep


def test_sigterm_sets_the_crawl_stop_and_no_request_is_admitted_after_it(monkeypatch, tmp_path, capsys):
    recorder = _Recorder()
    mod = _setup(monkeypatch, recorder)
    monkeypatch.setattr(mod, "get_global_rate_limiter", lambda: _Limiter())
    monkeypatch.setattr(utils, "_pause", lambda seconds, stop_event=None: stop_event.wait(GATE_TIMEOUT))
    admission = threading.local()

    class SamplingStop(mod._CrawlStopEvent):
        """Keeps, per thread, what the last stop check answered: for a request that reached HTTP,
        that is its admission check (the one right after the limiter)."""

        def is_set(self):
            value = super().is_set()
            admission.stopped = value
            return value

    events = _capture_event(monkeypatch, mod, SamplingStop)
    submitted = _count_submissions(monkeypatch, mod)
    base = [_work(f"W{i}") for i in range(1, 13)]
    main_thread = threading.main_thread().ident
    w2_in = threading.Event()
    after_stop = []

    def handler(call):
        after_stop.append(getattr(admission, "stopped", None))  # an attempt admitted before the stop is allowed
        if call.cites == "W1":
            assert w2_in.wait(GATE_TIMEOUT)
            signal.pthread_kill(main_thread, signal.SIGTERM)  # the cancel endpoint's SIGTERM
            events[0].wait(GATE_TIMEOUT)
            return _Resp(200, {"results": [_citing_row("W91")],
                               "meta": {"next_page": "https://api.openalex.org/works?filter=cites:W1&page=2"}})
        if call.cites == "W2":
            w2_in.set()
            events[0].wait(GATE_TIMEOUT)
            return _Resp(503)
        return None

    recorder.handler = handler

    def fake_search(**kwargs):
        kwargs["on_page"](base, {"count": len(base)})
        return base

    monkeypatch.setattr(mod, "search_openalex", fake_search)
    finished = []
    real_finish = mod.DatabaseManager.finish_search_run

    def finish(self, run_id, status, *args, **kwargs):
        finished.append((status, bool(events) and events[0].is_set()))
        return real_finish(self, run_id, status, *args, **kwargs)

    monkeypatch.setattr(mod.DatabaseManager, "finish_search_run", finish)
    monkeypatch.setattr(sys, "argv", [
        "x", "--db-path", str(tmp_path / "t.db"), "--query", "q", "--corpus-id", "1",
        "--include-upstream", "--no-include-downstream", "--related-depth-upstream", "1", "--max-related", "10",
    ])
    previous = signal.getsignal(signal.SIGTERM)
    try:
        with pytest.raises(SystemExit) as excinfo:
            mod.main()
        assert excinfo.value.code == 0
    finally:
        signal.signal(signal.SIGTERM, previous if callable(previous) or previous in (signal.SIG_DFL, signal.SIG_IGN) else signal.SIG_DFL)

    assert finished == [("cancelled", True)]  # the handler set the crawl's stop before anything else
    assert after_stop and all(value is False for value in after_stop)  # no HTTP admission after the stop
    assert not any(c.query.get("page") == "2" for c in recorder.calls)  # no second page
    assert [c.cites for c in recorder.calls].count("W2") == 1  # no retry
    assert len(submitted) <= len(base) and len(recorder.calls) <= len(submitted)
    events_out = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines() if line.startswith("{")]
    from dl_lit.db_manager import DatabaseManager

    db = DatabaseManager(db_path=tmp_path / "t.db")
    status = db.conn.execute("SELECT status FROM search_runs WHERE id = ?", (events_out[0]["runId"],)).fetchone()[0]
    db.close_connection()
    assert status == "cancelled"


def test_the_legacy_detail_wrapper_returns_no_publication_date(monkeypatch):
    def fake_request(**kwargs):
        return {"results": [_work("W1", date="2011-02-03")]}

    monkeypatch.setattr(OpenAlexScraper, "openalex_request_json", fake_request)
    rows = OpenAlexScraper.fetch_referenced_work_details(["W1"], None)
    assert len(rows) == 1 and "publication_date" not in rows[0] and rows[0]["cited_by_count"] == 0


# --- fix round 2 ---------------------------------------------------------------------------------

def test_sigterm_while_the_main_thread_holds_the_crawl_stop_lock_does_not_hang(monkeypatch, tmp_path, capsys):
    """The handler takes no lock. Here SIGTERM arrives while the main thread is inside the crawl
    event's own ``set()``, holding its internal lock: a handler that set that event (as a
    lock-guarded registry of events would) deadlocks; the lock-free flag does not."""
    import faulthandler

    recorder = _Recorder(handler=lambda call: _quota_429() if call.cites == "W1" else None)
    mod = _setup(monkeypatch, recorder)
    monkeypatch.setattr(mod, "get_global_rate_limiter", lambda: _Limiter())
    fired = []

    class LockHeldOnSet(mod._CrawlStopEvent):
        def set(self):
            if threading.current_thread() is threading.main_thread() and not fired:
                fired.append(True)
                with self._cond:  # the lock Event.set holds
                    signal.raise_signal(signal.SIGTERM)  # the handler runs right here
            super().set()

    _capture_event(monkeypatch, mod, LockHeldOnSet)
    base = [_work("W1"), _work("W2")]

    def fake_search(**kwargs):
        kwargs["on_page"](base, {"count": len(base)})
        return base

    monkeypatch.setattr(mod, "search_openalex", fake_search)
    monkeypatch.setattr(sys, "argv", [
        "x", "--db-path", str(tmp_path / "t.db"), "--query", "q", "--corpus-id", "1",
        "--include-upstream", "--no-include-downstream", "--related-depth-upstream", "1",
    ])
    previous = signal.getsignal(signal.SIGTERM)
    faulthandler.dump_traceback_later(60, exit=True, file=sys.__stderr__)  # a hang fails the run loudly instead of blocking it
    try:
        with pytest.raises(SystemExit) as excinfo:
            mod.main()
        assert excinfo.value.code == 0
    finally:
        faulthandler.cancel_dump_traceback_later()
        signal.signal(signal.SIGTERM, previous if callable(previous) or previous in (signal.SIG_DFL, signal.SIG_IGN) else signal.SIG_DFL)

    assert fired == [True] and mod._TERMINATING.is_set()
    run_id = [json.loads(l) for l in capsys.readouterr().out.strip().splitlines() if l.startswith("{")][0]["runId"]
    from dl_lit.db_manager import DatabaseManager

    db = DatabaseManager(db_path=tmp_path / "t.db")
    status = db.conn.execute("SELECT status FROM search_runs WHERE id = ?", (run_id,)).fetchone()[0]
    db.close_connection()
    assert status == "cancelled"


def test_a_terminating_process_stops_every_crawl_check(monkeypatch):
    mod = _load(monkeypatch)
    stop = mod._new_stop_event()
    assert not stop.is_set() and stop.wait(0) is False
    mod._TERMINATING.set()
    assert stop.is_set() and stop.wait(3600) is True  # returns at once: no wait starts
    limiter = utils.ServiceRateLimiter({"default": {"limit": 1000, "window": 1}, "openalex": {"limit": 1000, "window": 1}})
    limiter.impose_block("openalex", 3600)
    assert limiter.wait_if_needed("openalex", stop_event=stop) is False


def test_a_two_page_citing_fetch_keeps_the_callers_api_key(monkeypatch):
    monkeypatch.setenv("OPENALEX_API_KEY", "env-key")
    recorder = _Recorder()

    def handler(call):
        if call.query.get("page") == "2":
            return _Resp(200, {"results": [_citing_row("W3")], "meta": {}})
        return _Resp(200, {"results": [_citing_row("W2")],
                           "meta": {"next_page": "https://api.openalex.org/works?filter=cites:W1&page=2"}})

    recorder.handler = handler
    rows = OpenAlexScraper.fetch_citing_work_ids(
        "https://api.openalex.org/works?filter=cites:W1", _Limiter(), mailto="m@example.org",
        session=recorder, api_key="caller-key",
    )
    assert [r["openalex_id"] for r in rows] == ["W2", "W3"]
    assert len(recorder.calls) == 2
    assert [c.query["api_key"] for c in recorder.calls] == ["caller-key", "caller-key"]
    assert [c.query["mailto"] for c in recorder.calls] == ["m@example.org", "m@example.org"]


# --- fix round 3 ---------------------------------------------------------------------------------

def test_the_callers_api_key_wins_over_one_in_the_stored_or_next_page_url(monkeypatch):
    recorder = _Recorder()

    def handler(call):
        if call.query.get("page") == "2":
            return _Resp(200, {"results": [_citing_row("W3")], "meta": {}})
        return _Resp(200, {"results": [_citing_row("W2")],
                           "meta": {"next_page": "https://api.openalex.org/works?filter=cites:W1&page=2&api_key=page-key"}})

    recorder.handler = handler
    rows = OpenAlexScraper.fetch_citing_work_ids(
        "https://api.openalex.org/works?filter=cites:W1&api_key=stored-key", _Limiter(), mailto="m@example.org",
        session=recorder, api_key="caller-key",
    )
    assert [r["openalex_id"] for r in rows] == ["W2", "W3"] and len(recorder.calls) == 2
    for call in recorder.calls:
        assert "page-key" not in call.url and "stored-key" not in call.url
        assert parse_qsl(urlsplit(call.url).query).count(("api_key", "caller-key")) <= 1
        assert call.query["api_key"] == "caller-key"


def test_sigterm_during_an_executor_error_unwind_still_wakes_the_waiting_worker(monkeypatch, tmp_path, capsys):
    """An executor error unwinds the crawl; SIGTERM arrives right before the stop event's first
    set() could wake the workers. The worker held in its backoff still wakes on the event (its
    wait returns True), not by running out its timeout."""
    recorder = _Recorder(handler=lambda call: _Resp(503) if call.cites == "W1" else None)
    mod = _setup(monkeypatch, recorder)
    monkeypatch.setattr(mod, "get_global_rate_limiter", lambda: _Limiter())
    in_backoff = threading.Event()
    woke = []

    def pause(seconds, stop_event=None):
        in_backoff.set()
        result = stop_event.wait(GATE_TIMEOUT)
        # Woken by the event itself (its own flag set), not by running out the timeout: after a
        # timeout the crawl wait also answers True once SIGTERM's flag is up, so check the flag.
        woke.append(result and threading.Event.is_set(stop_event))
        return result

    monkeypatch.setattr(utils, "_pause", pause)
    signalled = []

    class SigtermBeforeFirstWake(mod._CrawlStopEvent):
        def set(self):
            if threading.current_thread() is threading.main_thread() and not signalled:
                signalled.append(sys.exc_info()[0])  # what the main thread was unwinding
                signal.raise_signal(signal.SIGTERM)  # the handler runs here: SystemExit, no wake yet
            super().set()

    _capture_event(monkeypatch, mod, SigtermBeforeFirstWake)

    class FailingPool(mod.ThreadPoolExecutor):
        submissions = 0

        def submit(self, fn, *args, **kwargs):
            FailingPool.submissions += 1
            if FailingPool.submissions == 2:
                assert in_backoff.wait(GATE_TIMEOUT)  # the first request is held in its backoff
                raise RuntimeError("executor failure")
            return super().submit(fn, *args, **kwargs)

    monkeypatch.setattr(mod, "ThreadPoolExecutor", FailingPool)
    base = [_work("W1"), _work("W2")]

    def fake_search(**kwargs):
        kwargs["on_page"](base, {"count": len(base)})
        return base

    monkeypatch.setattr(mod, "search_openalex", fake_search)
    monkeypatch.setattr(sys, "argv", [
        "x", "--db-path", str(tmp_path / "t.db"), "--query", "q", "--corpus-id", "1",
        "--include-upstream", "--no-include-downstream", "--related-depth-upstream", "1",
    ])
    previous = signal.getsignal(signal.SIGTERM)
    try:
        with pytest.raises(SystemExit) as excinfo:
            mod.main()
        assert excinfo.value.code == 0
    finally:
        signal.signal(signal.SIGTERM, previous if callable(previous) or previous in (signal.SIG_DFL, signal.SIG_IGN) else signal.SIG_DFL)

    assert signalled == [RuntimeError]  # SIGTERM arrived during the executor error's unwind
    assert woke == [True]  # the held worker woke on the event
    assert [c.cites for c in recorder.calls] == ["W1"]  # and made no retry
    run_id = [json.loads(l) for l in capsys.readouterr().out.strip().splitlines() if l.startswith("{")][0]["runId"]
    from dl_lit.db_manager import DatabaseManager

    db = DatabaseManager(db_path=tmp_path / "t.db")
    status = db.conn.execute("SELECT status FROM search_runs WHERE id = ?", (run_id,)).fetchone()[0]
    db.close_connection()
    assert status == "cancelled"


# --- final review: only request failures are ordinary batch failures (SFH 3) ---------------------

def _detail_batches_raising(monkeypatch, exc_for_first_batch):
    """A downstream crawl of 200 ids in two detail batches; the W1 batch raises, the other answers."""
    mod = _load(monkeypatch)

    def details(ids, *args, **kwargs):
        if str(ids[0]).rsplit("/", 1)[-1] == "W1":
            raise exc_for_first_batch
        return [{"openalex_id": wid, "title": f"t {wid}"} for wid in ids]

    monkeypatch.setattr(mod, "fetch_work_details_batch", details)
    base = [_work("W1000", refs=[f"W{i}" for i in range(1, 201)])]
    return mod, base


@pytest.mark.parametrize("exc", [
    requests.ConnectionError("connection reset"),
    utils.OpenAlexRedirectNotFollowed("OpenAlex answered a redirect (302) to https://elsewhere.example; not followed"),
    json.JSONDecodeError("Expecting value", "<html>", 0),
])
def test_a_request_failure_is_an_ordinary_batch_failure_named_by_type(monkeypatch, capsys, exc):
    mod, base = _detail_batches_raising(monkeypatch, exc)
    all_items = list(base)

    stats = mod._crawl_direction(base, 1, 0, None, "downstream", all_items, set(), None)

    assert stats["quota_exhausted"] is False and stats["added"] == 100
    out = capsys.readouterr().out
    assert f"Expansion detail request failed: {type(exc).__name__}:" in out


def test_an_attribute_error_in_row_mapping_fails_the_run(monkeypatch, capsys):
    mod, base = _detail_batches_raising(monkeypatch, AttributeError("'NoneType' object has no attribute 'get'"))

    with pytest.raises(AttributeError, match="no attribute 'get'"):
        mod.expand_references_recursive(base, 1, 0, 0, None, include_downstream=True, include_upstream=False)
