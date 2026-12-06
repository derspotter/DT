# Review fixes, phase 10: performance plus the parked extraction and upload rows — design

Date: 2026-12-06, revised the same day after spec pre-flight 1 (Codex) with the controller's rulings. Branch `review-fixes-10` (worktree from master `5260a9e`).
Source: `/home/jay/DT/.superpowers/sdd/2026-11-13-review-fixes-5-remaining/inventory.md`, the rows
themselves plus the sections "Reconciliation against master `c574aba`" (owner decisions of
2026-11-24) and "Phase 9" (rows parked there). Rows: BE-03, BE-11 residual, BE-35, BE-47, PY-07,
PY-08, PY-28, and the phase 9 parked rows FE-72, FE-73 and BE-60. Same method as phases 2 to 9:
Opus-medium implementers under subagent-driven development, Codex as the review gate, plus the
Claude review pass while Copilot is out of quota.

The owner's principle: secure and fast, not over-engineered; the smallest change that removes the
cost or the risk. Owner decisions already taken (2026-11-24): PY-07/PY-08 batch requests and refill
one pool, keeping the configured concurrency and the credit budget; PY-28 tries OpenAlex/Crossref
before Semantic Scholar, which becomes the fallback.

Every row was re-read on `5260a9e`; the line numbers are from that commit. All ten rows still
reproduce; none is closed without a change. Choices the owner has not made are marked
**controller call** (the owner may override any of them).

Timings below come from a scratch SQLite DB built for this spec (72,000 works in one corpus,
German and English titles, JSON author lists; `listCorpus` from this commit; arm64 server). They
motivate the decisions; no test asserts a wall-clock time. Never against
`dl_lit_project/data/literature.db` or any dev or prod DB.

## Problems (verified against master `5260a9e`)

### Backend reads

1. **BE-03:** the corpus list's `q` filter and the title, authors, source, metadata and download
   sorts call JS functions on every row of the corpus. `registerFunctions`
   (`backend/src/corpusList.js:135-143`) registers `dt_corpus_lower`, `dt_corpus_authors_key` and
   `dt_corpus_search_text`; `sortExpression` (`:174-186`) uses them for every text sort; the `q`
   filter is `instr(dt_corpus_search_text(w.title, w.authors, w.source), ?)` (`:361`), run twice
   per request (the grouped count `:376-381`, then the page). Measured on 72k rows: `q` 290–450 ms
   (450 ms when nothing matches), `title` 100 ms, `authors` 156 ms, `source` 90 ms, `metadata`
   196 ms; the default sort 4 ms. The functions exist for parity with `backend/scripts/corpus_list.py`
   (Python `str.lower()`, JSON-aware author key), which the golden tests in
   `backend/tests/corpus-list.test.js:66-87` enforce, including non-ASCII folding (`ÅNGSTRÖM`,
   `éclair`) and a needle spanning two fields (`employment ["smith`). SQLite's own `lower()` folds
   only ASCII, and FTS5 tokenizes, so neither keeps that parity.
2. **BE-47:** each listing rebuilds three label maps from whole tables: `loadPdfSourceLabels`
   (`corpusList.js:204-222`, all `ingest_source_metadata` rows of the corpus),
   `loadSearchSourceLabels` (`:224-231`, every `search_runs` row of every user) and
   `loadSeedProvenance` (`:235-257`, every seed marker of the corpus), called at `:394-396` on
   every request, even for a 200-row page. Nothing memoises them.
3. **BE-35 (hot paths only):** `app.js` has 131 inline `prepare(` calls. On this better-sqlite3
   build an inline `prepare().get()` of a one-row lookup costs about 14 µs, a hoisted statement
   about 1.5 µs. The calls that run on every request or poll are: `requireAuth`
   (`app.js:2109-2132`) through `getUserById` (`:1991-1995`), `ensureLastCorpus`
   (`:1321-1331`), `resolveCorpusRole` (`:1308-1315`, called twice per request) and
   `getCorpusRoleForUser` (`:1291-1296`); the `memoised` stamp query
   (`pipelineReads.js:50`, several times per poll); and the inline statements inside the live
   refresh routes (`/api/ingest/runs` `:6040`, `/api/ingest/stats` `:6050`,
   `/api/pipeline/daemon/status` `:6063`, `/api/pipeline/jobs/summary` `:6079`,
   `/api/pipeline/worker/status` `:6368`, `/api/downloads/worker/status` `:6408`, `/api/downloads`
   `:5691`) and the helpers they call. The other ~100 sites run on clicks and stay as they are.
4. **BE-11 residual:** the Kantropos browse (`GET /api/kantropos/corpora/:id/browse`,
   `app.js:3787`) stats the file of every pending work, not only the returned page:
   `listPendingKantroposWorkItems` (`app.js:1792-1894`) collects every pending `file_path`, and the
   loop at `:1849-1851` calls `upstreamFileIsPresent` (`:1896-1904`, `fs.statSync`) for each. The
   stats are needed for the count (`pending_items_count` excludes works whose PDF is gone,
   `:1919-1921`), but they run synchronously on the event loop, and "Load more" repeats all of them.

### Uploads and extraction

5. **FE-72:** multer 2.0.2 builds busboy without `defParamCharset`
   (`node_modules/multer/lib/make-middleware.js:38`), and busboy 1.6.0 decodes a plain
   `filename="…"` parameter as latin1. Browsers send the name as raw UTF-8, so `Müller_Ü.pdf`
   arrives as `MÃ¼ller_Ã….pdf` (reproduced with busboy directly). The `diskStorage.filename`
   callback (`app.js:4400-4408`) stores that garbled name on disk, in `staged_uploads`
   (`:4443`), and the upload answers it (`:4450-4453`). It then becomes the extraction's
   `ingest_source` and `base_name`, the seed source key, the `[file=…]` log tag, and the label stem
   when no title is extracted (`corpusList.js:213`).
6. **BE-60:** extractions queue per corpus (`enqueueExtractionTask`, `app.js:3271-3297`), so one
   staged upload extracted into corpora A and B runs twice at the same time. Both runs write and
   read the same page directory, `BIB_OUTPUT_DIR/<baseName>` (`existingPagesDir`, `:4502`;
   `get_bib_pages.py --output-dir BIB_OUTPUT_DIR` `:4722-4725`, which appends `<baseName>`; the
   scraper reads it as `--input-dir` `:4789`, `:4823`), including `source_metadata.json`
   (`:4682`, `:4763`). The success counter `countIngestEntries` (`:4809-4820`) counts
   `ingest_entries WHERE ingest_source = ?` for every corpus, so rows written by A's run count as
   B's yield: B can report `success` after producing nothing, and skip the escalation steps
   (`:4856-4874`).
7. **FE-73:** `extractForItem` (`frontend/src/App.svelte:2722-2755`) drops a reply that settles
   after a corpus switch (`stale()`, `:2730`). Meanwhile `persistStoredUploads` (`:781-810`) saved
   A's row with `extracting` mapped to `uploaded` (`normalizeStoredUploadStatus`, `:772-777`). On
   A→B→A, `refreshAll` → `restoreStoredUploads` (`:812-834`, `:2062`) shows the row as `uploaded`,
   so **Extract** is enabled (`:5041`) while the server runs (or queued) the extraction, and a
   second click starts a second paid run. The phase 9 attempt (final review F3) wrote the late
   reply into A's saved row; it was reverted because an older reply could overwrite a newer
   attempt and because the write pruned another corpus's saved row. Related, same code:
   `handleExtractionFrame` (`:4509-4547`) applies a `done`/`started` event to any current row with
   that file name, whatever the event's corpus, so an event for A can mark B's row.

### Python throughput

8. **PY-07:** keyword-search expansion handles one queue item at a time
   (`backend/scripts/keyword_search.py` `_crawl_direction`, `:391-489`). Per downstream item it
   may refetch the item (`fetch_work_by_openalex_id`, `:375-379`, one request per work), then ranks
   all candidates in sequential batches of 50 with a small `select` (`_rank_candidate_ids`,
   `:224-278`), then fetches the kept ones again with the detail `select`
   (`fetch_referenced_work_details`, `:442-448`; `dl_lit/OpenAlexScraper.py:267-375`). Per
   upstream item the citing list (`fetch_citing_work_ids`, `OpenAlexScraper.py:136-264`) already
   returns title, authors, year, DOI and type (`:168`), and the same works are fetched again for
   details. So most expanded works are fetched twice, and a depth-1 run with 200 seeds makes
   400+ sequential round trips. Credits: a filter list request costs 1 credit whatever its page
   size, a search-text request 10 (`dl_lit/keyword_search.py:191-194`); expansion requests are all
   filter requests.
9. **PY-08:** `do_enrich` (`backend/scripts/daemon/worker.py:1274-1472`) splits the claimed batch
   into waves of `min(len, workers, 32, RAG_FEEDER_ENRICH_WAVE_SIZE)` items (default wave 2,
   `:1324-1325`), opens a new executor per wave (`:1335`) and waits for the slowest item before the
   next wave. When enrichment fails, `_attempt_raw_download` (`:1188-1208`; a full OA/DOI/Unpaywall/
   mirror chain with 12 s timeouts) runs on the main thread inside the result loop (`:1358-1362`),
   so the other in-flight item's result waits and no new item starts.
10. **PY-28:** `process_single_reference` (`dl_lit/OpenAlexScraper.py:1063-1335`) tries the OpenAlex
    DOI lookup (step 0, `:1180-1214`), then Semantic Scholar's title match (`:1228-1257`), and only
    then Crossref (step 8) and the optional OpenAlex steps (`:1259-1304`). Semantic Scholar runs
    under a global 1 request/s limiter, so every DOI-less reference waits on it and enrichment is
    capped near 0.9 references/s whatever the worker count.

## Goals

- Typing in the corpus filter and sorting by text columns cost a few dozen ms on a 72k corpus, with
  results byte-for-byte equal to `corpus_list.py`, whoever wrote the rows (Node or Python). The
  request path never writes.
- A listing reads labels for its page only; per-request auth reuses a fixed set of prepared
  statements and still checks membership and roles on every request.
- The Kantropos browse never blocks the event loop on file stats, and paging does not restat.
- Non-ASCII upload names are stored as the user named them.
- Two corpora extracting the same upload do not share pages or count each other's rows.
- After A→B→A, a row whose extraction is still running shows it; a late reply or event never
  touches another attempt, another corpus's row or another corpus's saved rows.
- Keyword expansion (PY-07) and enrichment (PY-08) keep the configured concurrency and spend no
  more OpenAlex credits than today, but stop waiting on barriers and duplicate fetches. The source
  reorder (PY-28) is an owner decision with its own credit and field changes (D11).
- Crossref/OpenAlex answer first; Semantic Scholar only when they find no match.
- Each change has a test that fails on `5260a9e` and pins a mechanism (call counts, request
  counts, statement counts, query plans, stored names), never a duration.

## Revision after spec pre-flight 1

Codex pre-flight 1 (`.superpowers/sdd/2026-12-06-review-fixes-10-performance/spec-preflight-1.md`)
returned "needs fixes". The controller's rulings on it are folded into D1, D3–D11 and the
Non-goals, each marked **controller ruling (pre-flight 1)**. D2 is unchanged.

Codex pre-flight 2 (`spec-preflight-2.md`, same folder) found D1–D11's earlier findings addressed
except D7's symlink boundary and D9's quota stop, and raised new points on D1, D3, D6, D7, D8, D9,
D10 and D11. The controller's rulings are folded in, marked **controller ruling (pre-flight 2)**.

Codex pre-flight 3 (`spec-preflight-3.md`, same folder) raised D7's fresh root, producer writes
and hidden files, D8's pending-window recovery and duplicate scope, D9's limiter race and
exception type, and D3's scan. The rulings are folded in, marked **controller ruling (pre-flight
3)**; one finding (producer writes through symlinks) is rejected with its reason in D7.

Codex pre-flight 4 (`spec-preflight-4.md`, same folder): every finding accepted, marked
**controller ruling (pre-flight 4)**. D8 is rewritten around an idempotent POST, which replaces
the earlier duplicate (409) and "unknown means never enqueued" rules; D7's checks move before
`readdir` and enqueue; D9 closes the redirect, refill and billable-quota gaps; D3's test fixture
and assertions match the design.

Codex pre-flight 5 (`spec-preflight-5.md`, same folder): D8's replay lifetime and later refusals,
an unreachable D8 test, D9's return shape and payload. The rulings are folded in, marked
**controller ruling (pre-flight 5)**; D8 stays bounded (worst case: a rare duplicate paid run).

Codex pre-flight 6 (`spec-preflight-6.md`, same folder): four findings, all applied as Codex
proposed, marked **controller ruling (pre-flight 6)**: the boot id is checked by the server
before a retry can start work; outcome unknown stays in the session map; crawl rank batches use
the crawl's request path; two D8 test payloads and the cap-test states are corrected.

## Decisions

### Backend reads

**D1. Precomputed sort and search keys in a side table, refreshed in the background (BE-03),
controller call; refresh placement: controller ruling (pre-flight 1).**
- New table, created next to the `works` indexes in the schema setup (`app.js:1033-1034`) through
  an exported `ensureWorkSortKeys(db)` in `corpusList.js`:
  `CREATE TABLE IF NOT EXISTS work_sort_keys (work_id INTEGER PRIMARY KEY, title_key TEXT, authors_key TEXT, source_key TEXT, search_text TEXT)`
  plus `CREATE INDEX IF NOT EXISTS idx_work_sort_keys_stale ON work_sort_keys(work_id) WHERE search_text IS NULL`.
  A row whose `search_text` is NULL is stale (a computed `search_text` is never NULL; it can be
  `''`).
- Three triggers on `works`, plain SQL with no custom function, so Python's `sqlite3` writes
  (`db_manager.py`, workers, CLI) keep them fresh without any Python change:
  - `AFTER INSERT`: `DELETE FROM work_sort_keys WHERE work_id = NEW.id; INSERT INTO work_sort_keys (work_id) VALUES (NEW.id);`
  - `AFTER UPDATE OF id, title, authors, source` `WHEN OLD.id IS NOT NEW.id OR OLD.title IS NOT NEW.title OR OLD.authors IS NOT NEW.authors OR OLD.source IS NOT NEW.source`:
    `DELETE FROM work_sort_keys WHERE work_id IN (OLD.id, NEW.id); INSERT INTO work_sort_keys (work_id) VALUES (NEW.id);`
  - `AFTER DELETE`: `DELETE FROM work_sort_keys WHERE work_id = OLD.id;`
  Delete-then-insert, never `INSERT OR REPLACE`/`OR IGNORE`: an outer `INSERT OR IGNORE`/`UPDATE OR
  IGNORE` would impose its conflict policy on the trigger's statement and could leave a stale key.
  `ensureWorkSortKeys` also inserts one stale row per existing work
  (`INSERT INTO work_sort_keys (work_id) SELECT id FROM works WHERE id NOT IN (SELECT work_id FROM work_sort_keys)`);
  that is one indexed pass at boot, no JS function.
- **The request path never writes (ruling).** `listCorpus` only reads. Filling the keys is a
  background job, started in `index.js` next to `startPipelineJobRetention` (`index.js:104`), so tests drive it directly: `refreshWorkSortKeys(db)` computes at most 1,000 stale rows (about
  8 ms) with the existing JS functions (`searchableText`, `authorsSortKey`,
  `strOrEmpty(...).toLowerCase()`), in one write transaction with `busy_timeout = 0` (saved and
  restored as in `pipelineJobRetention.js:21-35`), so it never waits for a lock. Scheduling
  (controller ruling, pre-flight 2): after a batch that committed and left stale rows, the next
  batch runs on `setImmediate` (the event loop serves requests between batches); after
  `SQLITE_BUSY`, or when no stale row remains, the job falls back to the delayed 5 s poll
  (`SELECT 1 … WHERE search_text IS NULL LIMIT 1`, an index probe), so a held lock never causes a
  hot retry loop. The timer is `unref`'d. The first fill of
  72k rows takes about 72 batches.
- **Reading the keys.** When `work_sort_keys` exists, each key is a correlated scalar lookup on its
  primary key, with the JS function as the fallback:
  `COALESCE((SELECT k.search_text FROM work_sort_keys k WHERE k.work_id = w.id), dt_corpus_search_text(w.title, w.authors, w.source))`,
  and likewise `title_key`/`dt_corpus_lower(w.title)`, `authors_key`/`dt_corpus_authors_key(w.authors)`,
  `source_key`/`dt_corpus_lower(w.source)`. `COALESCE` is lazy, so the JS function runs only for
  rows still stale. Results never depend on the refresh; only the speed does. The scalar form needs
  no `k` alias in any `FROM` clause, so it drops unchanged into all three query shapes:
  - the general path (`fromOf`, `corpusList.js:364`): the `q` term and the sort key as above;
  - the large-corpus default sort (`:435-452`, `FROM works w WHERE EXISTS (…)${rest}`): only the
    `q` term in `rest` changes; the `FROM` and `ORDER BY w.year DESC, w.id DESC` stay, so
    `idx_works_year_id` still drives the scan and stops at `LIMIT`;
  - the `added` fast path (`:453-462`, `FROM corpus_works cw JOIN works w …`): only the `q` term in
    `pageWhere` changes; `idx_corpus_works_added` still serves the order.
  Without the table (the golden fixture, a DB Node has not booted on) the SQL is today's.
- User-visible: same rows, same order. Measured on 72k rows with fresh keys: `q` count 49 ms +
  page 44 ms (was 290–450 ms), `title` sort 35 ms (was 100 ms).
- Rejected: FTS5 (tokenizes; breaks substring and cross-field parity), columns on `works` (widens
  a Python-owned table read with `SELECT w.*`), computing keys in Python on write (every writer,
  including raw `sqlite3` scripts, would need the rule), an in-memory key cache (rebuilt on every
  worker commit), refreshing inside the request (pre-flight 1: a lock wait plus up to 5,000 keys
  before answering).
- Tests:
  - `corpus-list.test.js`: every golden case runs twice, on the fixture as today and after
    `ensureWorkSortKeys(db)` plus a full refresh, with equal output; and once more with the table
    present but every key stale (all fallbacks), equal again.
  - New `corpus-sort-keys.test.js` (1,000 works in a temp DB with the table, refreshed): the test
    wraps `dt_corpus_search_text`, `dt_corpus_lower` and `dt_corpus_authors_key` with counting
    functions (`db.function` re-registration after the first `listCorpus`). A `q` listing and a
    `title:asc` listing call them 0 times (on `5260a9e`: 1,000+ each). With `db.prepare` and
    `Statement.prototype.run` wrapped, a listing runs no `INSERT`/`UPDATE`/`DELETE`.
  - A raw `UPDATE works SET title = 'Zürich …'` through a Python `sqlite3` connection (the golden
    tests' interpreter; skipped when missing, like them) succeeds, and the next `q=zürich` listing
    finds the row (through the fallback, one function call); after one `refreshWorkSortKeys`, 0
    calls. An `INSERT OR IGNORE` and an `UPDATE OR IGNORE` on `works` leave the key stale, not old.
  - `refreshWorkSortKeys` with 2,500 stale rows computes 1,000 per call; with a second connection
    holding `BEGIN IMMEDIATE`, it returns "busy" at once, writes nothing, and the connection's
    `busy_timeout` reads its old value afterwards.
  - Query plans (`EXPLAIN QUERY PLAN`): with `q` set, the large-corpus default sort still uses
    `idx_works_year_id` and the scoped `added` sort `idx_corpus_works_added`, neither with
    `USE TEMP B-TREE FOR ORDER BY`.


**D2. ASCII fast path for the status sorts (BE-03).**
- `metadata` and `download` sort on short status words, which change on every worker step, so
  they get no stored key. `sortExpression` returns, for column `x`:
  `CASE WHEN typeof(x) = 'text' AND length(CAST(x AS BLOB)) = length(x) THEN lower(x) ELSE dt_corpus_lower(x) END`.
  For ASCII text SQLite's `lower()` equals Python's; NULL, numbers and non-ASCII text still take
  the JS function, so the empty-string and non-ASCII cases stay exact.
- Measured: 49 ms (was 196 ms). Test: golden `metadata`/`download` cases unchanged; in
  `corpus-sort-keys.test.js` a `metadata:asc` listing of 1,000 ASCII statuses calls
  `dt_corpus_lower` 0 times (on `5260a9e`: 1,000).


**D3. Labels for the returned page only (BE-47), controller ruling (pre-flight 1); key
normalization and tie-break: controller ruling (pre-flight 2).**
- No memo (pre-flight 1: worker heartbeats move `data_version` even when idle, and a memo would
  keep whole-corpus maps of every visited corpus). Instead the three loaders take the keys they
  need, bound through `json_each(?)`:
  - `loadSeedProvenance(db, corpusId, workIds)`: today's query plus
    `AND work_id IN (SELECT value FROM json_each(?))` (ids bound as JSON numbers), first-wins rule
    unchanged, with an explicit tie-break (controller ruling, pre-flight 2):
    `ORDER BY marked_at DESC, rowid DESC`, so of two markers with the same `marked_at` the one
    inserted later wins, whatever index SQLite picks. `corpus_list.py`'s `load_seed_provenance`
    (`backend/scripts/corpus_list.py:124-135`), the golden oracle, gets the same `ORDER BY`, in the
    same task. Today the tie follows scan order, which the page predicate can change (pre-flight 2
    reproduced a flip);
  - `loadSearchSourceLabels(db, keys)`: `SELECT id, query FROM search_runs WHERE id IN (SELECT value FROM json_each(?))`,
    keys from the page's `search:` origins, `run_id`s and `search` markers, bound as JSON numbers
    when they are integer text (the map stays keyed by `pyStr(row.id)` as today);
  - `loadPdfSourceLabels(db, corpusId, keys)`: keys are the page's `pdf` marker keys and origin
    keys after `pyStrip`. The stored side gets the loader's own normalization (controller ruling,
    pre-flight 2): each row's `ingest_source` is `pyStrip`ped in JS, as today (`:213`), and kept
    only when it is one of the keys. The scan is scoped (controller ruling, pre-flight 3): a scoped
    request runs a separate `SELECT … FROM ingest_source_metadata WHERE corpus_id = ? ORDER BY rowid`,
    so the primary key `(corpus_id, ingest_source)` (`app.js:921-934`) limits it to the corpus; an
    unscoped request (no corpus) keeps today's query, plus `ORDER BY rowid`. `ORDER BY rowid` is
    today's full-scan order, and the loop keeps today's last-row-wins `labels.set`, so when two
    padded keys normalize to the same value the same row wins as today. The map is filled exactly
    as today, including the `(None, key)` entries. (No SQL `trim(…) IN json_each(?)`: pre-flight 3
    showed it still scans the whole table.)
- Order: page rows first, then provenance for their ids, then the pdf and search keys that the
  rows and the provenance name, then `sourceLabelForWork` per row as today.
- **The `seed` sort** orders by the label itself, so it needs labels for the whole filtered set:
  it runs the same loaders with the keys of the full filtered `light` row set
  (`corpusList.js:408`), once per request, as today; nothing is kept after the request.
- User-visible: none, with one exception (controller ruling, plan pre-flight 1): when two seed
  markers of one work have the same `marked_at`, the later-inserted one now always wins, so that
  work's seed label (and its place in the `seed` sort) can differ from what today's scan order
  happened to pick.
- Tests, `corpus-list.test.js`: golden cases unchanged. The parity fixture
  (`fixtures/corpus-list.sql`) gains an `ingest_source_metadata` row whose `ingest_source` is
  padded with spaces and U+00A0, and two markers for one work with equal `marked_at` and different
  labels, plus two `ingest_source_metadata` rows of one corpus whose keys (`k` and ` k `) normalize
  to the same value with different titles; golden cases (default, `seed:asc`, `seed:desc`, with
  `q`) pin the padded match, the padded-duplicate winner and the later-inserted marker in both
  implementations. The fixture's `ingest_source_metadata` gets the production key,
  `PRIMARY KEY (corpus_id, ingest_source)` (`app.js:921-934`), and `EXPLAIN QUERY PLAN` of the
  scoped PDF-label query shows an index search with `corpus_id=?`, not a scan (controller ruling,
  pre-flight 4). With `db.prepare` wrapped and 1,000 extra `search_runs` rows and 1,000 extra
  markers in another corpus, a 5-row page's search-label and marker statements return at most the
  page's keys and the returned works' markers (counted from the wrapped `.all` results; on
  `5260a9e` the `search_runs` read returns every row). The PDF-label query is not in that count:
  by design it returns the scoped corpus's metadata rows and filters them in JS. The seed-sort golden cases (both directions, with `q`,
  paged) stay equal to the script.

**D4. A fixed set of cached statements on the hot paths (BE-35), controller call on scope;
fixed-shape rule: controller ruling (pre-flight 1).**
- New `cachedStatement(db, sql)` in `dbHelpers.js`: a `WeakMap<db, Map<sql, Statement>>`.
  better-sqlite3 recompiles a cached statement after a schema change itself, and statements here
  are used with `.get`/`.all`/`.run` only (no open iterators).
- Only fixed SQL strings (literals with `?` parameters) go through it, so the cache holds a fixed,
  small set. A statement whose text depends on the request is never cached: the jobs-summary route
  (`app.js:6079-6203`) builds its `IN (…)` from the requested id list and types (`:6113`, `:6117`), so it stays inline (its
  rewrite to `json_each(?)` is not needed for this row).
- Used by: `getUserById`, `getCorpusRoleForUser`, `resolveCorpusRole`, `ensureLastCorpus` (its
  select and update), the `memoised` stamp query, and the fixed-text statements in the
  live-refresh routes and the helpers they call (Problem 3's list, minus jobs-summary's dynamic
  one). The implementer lists the converted sites in the commit message; click-path sites stay
  inline.
- Statements are cached, results are not: membership and role are still read from the DB on
  every request (phase 2's rule), so a revoked membership takes effect on the next request.
- User-visible: none (about 50 µs less per authenticated request).
- Tests, new `hot-statements.test.js`: with `jest.spyOn(Database.prototype, 'prepare')`, two
  `GET /api/auth/me` requests prepare the `getUserById` SQL at most once in total (on `5260a9e`:
  once per request); two `GET /api/pipeline/worker/status` polls prepare no statement on the
  second poll. Removing the caller's `user_corpora` row between two requests turns the second
  into the no-access answer (role read per request). `cachedStatement`'s map holds the same
  number of entries after 20 jobs-summary polls with different id lists as after one.

**D5. Async, shared, bounded file probes for the Kantropos browse (BE-11 residual), controller
call; sharing and bounds: controller ruling (pre-flight 1).**
- The count keeps today's meaning (missing PDFs excluded) and today's predicate
  (`stat(...).isFile() === true`; a directory or error counts as missing). After the read
  transaction, `listPendingKantroposWorkItems` becomes `async` and probes the distinct pending
  paths through a module-level prober:
  - **shared in-flight probes:** a `Map<probeKey, Promise<boolean>>`, where the key is the exact
    trimmed stored path (no `path.resolve` or other normalization; the same key is stat'ed), so
    concurrent browses of the same target wait on one probe per file;
  - **global concurrency cap:** at most 16 `fs.promises.stat` calls in flight across all requests
    (a small counter-and-queue semaphore);
  - **bounded cache:** `Map<probeKey, { present, at }>`, TTL 60 s, at most 100,000 entries;
    on overflow the oldest-inserted entries go first (the `Map`'s insertion order); expired
    entries are dropped when read.
- `buildKantroposBrowsePayload` already is `async`; its caller awaits it.
- User-visible: the same counts and flags, except that a PDF that appears or disappears shows in
  counts and flags up to 60 s late. The server stays responsive while a large target loads.
  Accepted cost, from phase 6's measurement
  (`2026-11-14-review-fixes-6-read-path-design.md:375-381`): for 24k paths, sync `statSync` took
  39 ms of blocked event loop, async `stat` 1.4 s of wall time. A cold browse of a large target is
  therefore slower to answer (but blocks nothing); warm browses within 60 s probe nothing.
- Tests, `kantropos-browse.test.js`: with spies on `fs.statSync` and `fs.promises.stat`, a browse
  of a target with 30 pending works (5 with missing files, 1 whose path is a directory) and
  `pendingLimit=10` answers today's `pending_items_count` and `pending_skipped_missing_file`,
  calls `fs.statSync` 0 times for those paths (on `5260a9e`: 30) and `fs.promises.stat` 30 times;
  two concurrent browses call it 30 times in total; a second browse within 60 s calls it 0
  times; with an injected clock past 60 s, 30 again. With a stat stub that never resolves, no
  more than 16 calls are outstanding. With the bound set to 10 for the test, the cache never holds
  more than 10 entries.

### Uploads and extraction

**D6. Upload names decoded as UTF-8 (FE-72), controller ruling (pre-flight 1).**
- Checked first, as ruled: the installed multer (2.0.2) does not pass busboy's
  `defParamCharset`; `make-middleware.js:38` builds `Busboy({ headers, limits, preservePath })`
  and multer has no such option (`grep defParamCharset` finds nothing in `multer/index.js` or
  `lib/`). So the ruled fallback applies: a fatal UTF-8 byte round-trip.
- In the `diskStorage.filename` callback (`app.js:4400`), first
  `const name = recoverUtf8Name(String(file.originalname || ''))`, then today's separator
  sanitization and `path.basename` on the decoded name, then `clampUtf8Name`. `recoverUtf8Name`:
  if any char is above U+00FF, return the value unchanged (busboy decoded it from `filename*`);
  else take `Buffer.from(value, 'latin1')` and decode it with
  `new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })` (`ignoreBOM` keeps a leading U+FEFF,
  which the default decoder drops; controller ruling, pre-flight 2); return the decoded text if decoding succeeds and the
  bytes contain any byte ≥ 0x80, else the value unchanged.
- **Documented ambiguity:** once multer hands over `originalname`, the plain and extended
  (`filename*`) forms cannot be told apart for names made only of chars ≤ U+00FF. An extended
  name that is literally `MÃ¼ller.pdf` (valid UTF-8 when re-encoded) is changed to `Müller.pdf`.
  Browsers send the plain form with raw UTF-8, so this is the accepted scope. A raw UTF-8 name
  containing U+FFFD is decoded correctly (the fatal decoder accepts it; pre-flight 1's case).
- Rejected: forking multer to pass `defParamCharset: 'utf8'` (a dependency fork for one line).
- The frontend needs no change: rows show `item.name` from the `File` object and use the returned
  `filename` as the key. Python receives the stored name as a UTF-8 argument already.
- **Names already stored stay as they are** (controller call): renaming them would break the
  `staged_uploads` rows, `ingest_source` keys, seed markers, `works.origin_key`/`source_pdf` and
  saved upload rows that point at them. Their only visible effect is a garbled label stem where no
  title was extracted; a re-upload gets the right name.
- Tests, `staged-uploads.test.js`: an upload attached as `Müller Ü.pdf` answers a `filename` ending
  in `-Müller Ü.pdf`, that file exists in the uploads directory, and `staged_uploads` holds the
  same name (on `5260a9e`: `MÃ¼ller Ã….pdf`). A hand-built body with
  `filename*=UTF-8''%E2%82%AC.pdf` stores `-€.pdf`. A raw latin1 byte name (`0xFC`, invalid
  UTF-8) is stored as busboy decoded it (`ü`). A raw UTF-8 name containing U+FFFD keeps it. A raw
  UTF-8 name that starts with a BOM (`EF BB BF` + `Ü.pdf`) keeps its U+FEFF. A raw
  UTF-8 name `a/..\\Ü.pdf` is sanitized after decoding (stored as `-Ü.pdf`). Import and
  extraction of the UTF-8 name pass the ownership check.

**D7. Per-corpus page directory, strict artifact boundaries, corpus-scoped success counts
(BE-60), controller call; boundaries and counts: controller ruling (pre-flight 1); symlink checks:
controller ruling (pre-flight 2).**
- **Order of checks unchanged:** phase 9's submitted-corpus binding, write check, filename
  validation and staged-owner check (`app.js:4477-4501`) run first; the artifact lookup comes
  after them.
- **Per-corpus pages.** A run's pages live in `BIB_OUTPUT_DIR/corpora/<corpusTag>/<baseName>`
  (`corpusTag` as today: the id or `none`). `get_bib_pages.py` gets the checked page directory
  itself, `--output-dir BIB_OUTPUT_DIR/corpora/<corpusTag>/<baseName>` (an `--output-dir` whose
  last component equals the PDF's stem is written into directly, so producer and route agree
  even for a stem equal to the corpus id); the scraper's `--input-dir` and the
  `source_metadata.json` reads use the same directory.
- **Fresh root (controller ruling, pre-flight 3).** Start-up creates only `BIB_OUTPUT_DIR`
  (`app.js:2848`). After the authorization checks and before enqueue, the route runs
  `fs.mkdirSync(BIB_OUTPUT_DIR/corpora, { recursive: false })` (an `EEXIST` is fine) and then
  requires `fs.lstatSync` of it to be a real directory (not a symlink); otherwise 404 with today's
  text. So on a fresh root the deepest existing ancestor of a new page directory is `corpora/`,
  which passes the strict-descendant rule below; the rule itself is unchanged.
- **Strict boundary, kept light (controller ruling, pre-flight 2).** Pre-flight 2 showed that a
  check of the leaf alone misses a missing leaf under a symlinked parent (`get_bib_pages.py`
  creates the leaf itself, `get_bib_pages.py:314-320`), symlinked PDFs inside a valid directory (the
  scraper's recursive glob follows them, `APIscraper_v2.py:1048-1049`) and a symlinked sidecar
  (Node reads it, `app.js:4682`, `:4763`). So:
  - **Node, in the route, before `readdir` and enqueue (controller ruling, pre-flight 4):** right
    after the authorization checks and the `corpora/` initialization, the route selects the
    directories (the corpus page directory, or the reuse directory by the reuse rule below), checks
    them with `checkArtifactPath`, and only then runs today's existence and `readdir` checks
    (`app.js:4508-4514`) and enqueues. The task receives the checked paths and never rebuilds them,
    so a failed check answers its 404 before the `202`, before the page-count child and before any
    Gemini upload. These steps belong to a new attempt only; a replay of a known attempt id is
    answered from the attempt map before them (D8, controller ruling, pre-flight 5). New `checkArtifactPath(root, target)`. It walks the components of
    `target` below `root`; every component that exists must be a real directory by `fs.lstatSync`
    (not a symlink); the deepest existing ancestor's `fs.realpathSync` must be strictly inside
    `fs.realpathSync(root)` (`startsWith(rootReal + path.sep)`, never equal). It runs on the
    `--output-dir`, the page directory and the reuse directory. `ensureInsideDirectory` (`app.js:1455-1459`, lexical, accepts the root) is
    not used for artifacts. A failed check answers 404 with today's text before any child starts.
  - **Node, sidecar:** `source_metadata.json` is read only when `fs.lstatSync` shows a regular
    file (not a symlink); otherwise it is treated as absent, with today's "not found" log line.
  - **Python, PDF walk:** `APIscraper_v2.py`'s directory mode replaces
    `glob.glob(os.path.join(input_dir, "**/*.pdf"), recursive=True)` (`:1049`) with
    `os.walk(input_dir, followlinks=False)`, skipping any file for which `os.path.islink` is true
    (symlinked directories are not descended by `followlinks=False`), keeping `.pdf` files
    case-sensitively as the glob did, sorted as today. Hidden entries are treated as the glob
    treated them (controller ruling, pre-flight 3): directories whose name starts with `.` are
    pruned from `dirnames` in place, files whose name starts with `.` are skipped, and the final
    list is `sorted()` by full path.
- **Producer writes through symlinks: not checked (controller ruling, pre-flight 3, rejected).**
  Pre-flight 3 asked for temp-file-and-replace writes in `get_bib_pages.py`, because its writes
  follow a symlink already sitting in the leaf. Threat model: nothing in the app can create a
  symlink under `BIB_OUTPUT_DIR` (uploads are multer files with sanitized names; only host
  processes write there), so a planted symlink needs shell access to the server, which already
  beats any check here. The read-side checks above stay; `get_bib_pages.py` is not changed.
- **Reuse rule** (upload gone, `!inputExists`, `:4510-4514`, `:4678-4720`): the corpus's own
  directory first; else the legacy shared `BIB_OUTPUT_DIR/<baseName>`, only when its realpath is a
  strict descendant of `BIB_OUTPUT_DIR` and not inside `BIB_OUTPUT_DIR/corpora` (and
  `baseName !== 'corpora'`). Another corpus's directory under `corpora/` is never reused. A
  directory is a candidate only when the scraper would find an input in it (its
  `_list_input_pdfs` rule: a regular, non-hidden file ending in lowercase `.pdf`, no symlink,
  walking non-hidden subdirectories), so a directory the scraper would skip never wins
  (final review). Legacy directories are not moved or deleted.
- **Documented consequence:** after the deploy, if the upload is gone and only corpus A has
  extracted pages, an extraction into B answers 404 (`EXTRACTION_UPLOAD_MISSING`). Staged uploads
  are never pruned today, so this needs a manual deletion.
- **Corpus-scoped counts on every success path.** `countIngestEntries` counts
  `WHERE ingest_source = ? AND corpus_id IS ?` with the run's corpus id (`APIscraper_v2.py:875`
  writes it). The same before/after count now also guards the two branches that today report
  success on a zero exit code alone: the reused-pages run (`:4702-4716`) and the early inline
  fallback (`runInlineFallback`, `:4650-4677`). Each takes its count before its scraper call and
  reports `success` only when the corpus-scoped count grew; else `done status=failed` with
  `reason=zero_yield` (reuse) or the existing failure path (inline).
- One corpus still runs one extraction at a time (its queue); two corpora run in parallel, each
  with its own pages and its own Gemini upload, as today.
- User-visible: a run in one corpus no longer reports another corpus's references as its own, no
  longer reads half-written pages from a parallel run, and a zero-yield reuse or inline run says
  failed instead of done.
- Tests, `extraction-models-route.test.js` harness (fake interpreter) or a new
  `extraction-corpora.test.js`:
  - two extractions of one staged upload into corpora 1 and 2 give `get_bib_pages.py` two
    different `--output-dir` values, each under `corpora/`, and each scraper `--input-dir` is its
    own corpus's directory (on `5260a9e`: equal);
  - a fake page-mode scraper for corpus 2 that inserts one `ingest_entries` row with
    `corpus_id = 1` makes corpus 2 escalate through both inline steps and end
    `done status=failed reason=zero_after_escalation` (on `5260a9e`: `status=success` after the page
    step);
  - the same fake on the reuse branch and on the early inline branch (fake `get_bib_pages` exit 1)
    ends `status=failed` (on `5260a9e`: `success`);
  - with the upload deleted: a legacy `BIB_OUTPUT_DIR/<baseName>` is reused; a
    `corpora/1/<baseName>` is not reused for corpus 2 (404); a corpus directory that is a symlink to
    a directory outside `BIB_OUTPUT_DIR` answers 404 and starts no child;
  - an unowned staged name answers today's 404 before any artifact path is touched (no `stat`
    under `BIB_OUTPUT_DIR`);
  - symlinks (controller ruling, pre-flight 2): `corpora/` made a symlink to a directory outside
    the root, with the leaf `corpora/2/<baseName>` missing, answers 404 and starts no child
    (on `5260a9e` there is no such check); a `source_metadata.json` that is a symlink is not read;
  - fresh root (controller ruling, pre-flight 3): with `BIB_OUTPUT_DIR` empty (no `corpora/`), the
    first extraction succeeds, `corpora/` exists afterwards as a real directory, and
    `get_bib_pages.py` received `--output-dir …/corpora/<id>/<baseName>`;
  - Python, `test_apiscraper_v2_args.py` (or a new `test_apiscraper_dir_walk.py`): in a valid
    input directory holding `a.pdf`, a symlink `b.pdf` to a PDF elsewhere and a symlinked
    subdirectory with `c.pdf`, the directory mode processes only `a.pdf` (on `5260a9e`: all
    three); `.hidden.pdf` and `.cache/d.pdf` are skipped, and `z/e.pdf` comes after `a.pdf`
    (sorted full paths).

**D8. Idempotent extraction attempts, shared by the request, the reply and the events (FE-73),
controller ruling (pre-flight 1); delivery: pre-flight 2; user scoping: pre-flight 3; idempotent
POST and reconnect placement: pre-flight 4; replay window, boot id and refusals: controller
ruling (pre-flight 5).**

Scope note (controller, pre-flight 5): D8 stays bounded and simple. Its worst case is a rare
duplicate paid extraction, not a security hole; where an outcome cannot be confirmed, the row
says so and the user decides.

- **Attempt id.** Each click on **Extract** makes an opaque id (`crypto.randomUUID()`).
  `extractBibliography(filename, { corpusId, attemptId })` (`frontend/src/lib/api.js:293`) sends it
  in the body. The route (`app.js:4477`) accepts `attemptId` when it is a string (checked first)
  matching `^[A-Za-z0-9_-]{8,64}$`; else `400 { error: 'Invalid attemptId', boot_id }`. An absent id is
  allowed and means none (old clients; such runs get no attempt entry). The structured `started`
  and `done` events (`sendEvent`, `:4532`, `:4552`) carry `attempt_id`. Text log lines are
  unchanged.
- **Boot id.** `createApp` draws `bootId = crypto.randomUUID()` once per process. Every POST and
  status GET reply carries `boot_id`; `/api/auth/me` (`app.js:3765`) carries it too, so the client
  knows the current boot id from sign-in on. A restart changes it.
- **Retries carry the expected boot id (controller ruling, pre-flight 6).** An automatic retry sends
  `expectedBootId`: the boot id of the attempt's first valid acknowledgement if it has one, else
  the boot id the client knew **at the click**, snapshotted into the entry then (controller ruling,
  plan pre-flight 1: a later `/me` read, for example on a corpus switch, may already carry a
  restarted server's id and must not let a retry pass the guard). A first POST from a
  fresh click sends none, and the attempt takes its `bootId` from its first valid acknowledgement
  (so a stale `/me` value never turns a confirmed new run into outcome unknown). The server checks
  `expectedBootId`, when present, right after authorization and the `attemptId` check, before the
  map lookup, any filesystem work or enqueue; a mismatch answers
  `412 { error: 'Server restarted', code: 'boot_changed', boot_id }`, a definite answer that starts
  nothing. The client then shows outcome unknown.
- **One server map, keyed by user and attempt.** In `createApp`: `attempts`, a `Map` from the key
  `userId:attemptId` to `{ corpusId, filename, state, at, endedAt }`, `state` one of `queued`,
  `running`, `success`, `failed`, set at enqueue, at `started` and at `done` (`endedAt` at `done`).
  It serves the idempotent POST and the status GET; another user's id is never visible.
- **Replay window (controller ruling, pre-flight 5).** `REPLAY_WINDOW = 1 h`. A terminal entry is
  kept until `endedAt + REPLAY_WINDOW`. Eviction removes only expired terminal entries. The cap is
  1,000 entries; if, after removing expired entries, the map is full of active or unexpired
  entries, a new attempt answers `429 { error: 'Too many extractions in progress', boot_id }` before
  enqueue (backpressure). **Per-user limit (controller ruling, Task 4 security review):** one user
  may hold at most 20 live entries (active or unexpired terminal); past that, that user's new
  attempt answers 429 before enqueue, so one user cannot exhaust the global cap. So within one process, a replay of any id inside the window finds its
  entry. A restart empties the map (and kills running extractions); the boot id tells the client.
- **Request order (controller ruling, pre-flight 5).** Authorization runs on every request, replay
  or not: `requireAuthMiddleware`, `bindSubmittedCorpus`, `requireCorpusWriteAccess`, the
  `attemptId` check, filename validation and the staged-owner check (`ownsStagedUpload`, a DB
  lookup). Then the map lookup, before any filesystem check that only a new run needs:
  - **known id, same corpus and file:** never enqueue again; answer
    `202 { attempt_id, state, boot_id }` with the current state (a replay; no `corpora/` init, path
    check, existence check or `readdir`);
  - **known id, other corpus or file:** `409 { error: 'attemptId already used', boot_id }`, nothing enqueued;
  - **new id:** the D7 steps (`corpora/` init, path checks, reuse selection, existence and
    `readdir`), then, in one synchronous step with the capacity check, insert `{ state: 'queued' }`
    and enqueue; answer `202 { attempt_id, state: 'queued', boot_id }`.
- **Status GET.** `GET /api/extract-bibliography/attempts/:attemptId` (`requireAuthMiddleware`)
  reads `(caller, attemptId)` and answers `{ state, boot_id }` when the entry exists and the caller
  can still read its corpus (`resolveCorpusRole`); otherwise `{ state: 'unknown', boot_id }`.
- **Attempt frames go to the initiating user only.** `broadcastEvent(payload)`
  (`logSocket.js:111-114`) gains an optional target: an extraction event that carries
  `attempt_id` also carries the initiator's `user_id` server-side, and `deliver` sends it only to
  that user's sockets (still subject to `canReceive`); `user_id` is removed from the frame before
  sending. Events without an attempt id keep today's corpus delivery.
- **Client map.** A module-level `extractionAttempts = new Map()` in `App.svelte`, key
  `${authUser.id}:${corpusId}:${backendFilename}`, value
  `{ attemptId, bootId, clickBootId, startedAt, status, message, resolved, ambiguous, checkDeferred, retryTimer }`.
  `bootId` is set from the attempt's first valid acknowledgement (pre-flight 6); `clickBootId` is
  the boot id known at the click (plan pre-flight 1). Sign-out
  (`sessionEpoch` bump, `:1992`, `:2011`) clears the map and cancels every `retryTimer`.
- **Row states.** Busy (`extracting`/`queued`, **Extract** disabled), terminal (`extracted`,
  `failed`), or **outcome unknown**: message "Outcome unknown — check the seed list", **Extract**
  enabled. Outcome unknown is terminal for the client entry.
- **Resolving a submission.** An attempt is unresolved from the click until a definite answer:
  - a `202` with a state, or a status reply `queued`/`running`/`success`/`failed`, from the same
    boot id: resolved, applied;
  - a 4xx (except 408) on the **first** POST, with no earlier ambiguous failure: `failed` with the
    error text (nothing was enqueued);
  - a 4xx (except 408) on a **retry** after an ambiguous failure is not proof about the first POST
    (controller ruling, pre-flight 5: access or artifacts may have changed since): the client
    sends one caller-scoped status GET; a definite state whose `boot_id` equals the boot id that
    retry sent (the click-time snapshot or the acknowledged one) is applied, anything else
    (`unknown`, another error, another boot id) makes the row outcome unknown. A
    `412 boot_changed` is handled before this rule: outcome unknown at once, no GET (controller
    ruling, plan pre-flight 1).
- **Ambiguous failures are retried with the same id, for at most 10 minutes (controller ruling,
  pre-flight 5).** Ambiguous: no HTTP status (network error, timeout, aborted fetch), 408, 500,
  502, 503, 504. The client resends the POST with the **same** id after 2 s, 5 s, 10 s, then every
  30 s, until 10 minutes after the click (well inside the 1 h replay window). Before each send, the
  scheduled retry rechecks that the session is unchanged and that the entry still holds this
  attempt id unresolved; a `done` event for the attempt or a sign-out cancels the timer. Stops:
  - a `412 boot_changed` answer to a retry (pre-flight 6), or a status reply whose `boot_id`
    differs from the attempt's `bootId`: the server restarted, so a lost first POST can no longer
    be told apart; no more retries; the row shows outcome unknown;
  - 10 minutes elapsed without a definite answer: the same.
- **Who may change upload status.** Only, and only for an entry holding the same attempt id: the
  POST replies (first and retries; this replaces the `corpusScopeEpoch` drop, `stale()`, `:2730`,
  so after A→B→A the reply still lands; the session check stays), structured events
  (`handleExtractionFrame`, `:4509-4547`) whose `attempt_id` equals the entry's id for
  `(user, event.corpus_id, filename)` (no cross-tab adoption), and status replies. The text-log
  handler `updateExtractionProgressFromLog` (`:1127-1330`) stops changing upload status: its
  `updateUploadByBackendFilename` call (`:1260`) goes; it still drives the progress bar.
- **Terminal wins.** Once an entry is `extracted`, `failed` or outcome unknown, nothing later for
  that id changes it, except that a `done` event for the attempt replaces outcome unknown with the
  real result.
- **Visible row.** An entry change updates the visible row (by `backendFilename`) only when the
  entry's user is the signed-in user and its corpus equals `currentCorpusId` exactly (numbers;
  `null` matches only `null`). No path writes rows of other corpora or another corpus's
  `localStorage` key.
- **Status checks, for missed events.** A zero-yield or failed run leaves no ingest row, so the
  ingest-runs poll cannot reveal it; the status GET does. For a resolved, non-terminal entry of
  the shown corpus it runs on restore (`restoreStoredUploads`, after overlaying the busy state,
  `:5041`) and on log reconnect, inside the socket's `onopen` handler after its identity guard
  (`if (logsSocket !== ws) return`, `App.svelte:4583-4584`). While the attempt is unresolved
  neither runs; the entry records `checkDeferred: true`, and one GET follows the `202`. A status
  reply applies only to a resolved entry that still holds that attempt id and is not terminal:
  `success`/`failed` apply as terminal, `queued`/`running` keep the row busy, `unknown` or another
  boot id makes the row outcome unknown. A status reply for an unresolved entry is ignored (the
  guard), except the reconciliation GET above.
- **Restore of terminal entries.** An `extracted` or `failed` entry sets the row's status and
  message, then `persistStoredUploads()` saves it under the active user and corpus key, and only
  then the entry is deleted.
- **Outcome unknown stays in the session map (controller ruling, pre-flight 6)** until a matching
  `done` event, a new attempt for that row, or sign-out. Restoring the row overlays it and does not
  delete it, so a late `done` after switching away and back still finds its attempt id.
  `persistStoredUploads` leaves the outcome-unknown message out of the saved row (saved as
  `uploaded` with no message), so a reload still shows the row idle.
- Rejected: writing late replies into the saved row (the reverted F3); an ingest-runs column keyed
  by attempt; a 409 for any repeated id (pre-flight 3); unbounded retries (pre-flight 4, replaced
  by the 10-minute cap and the boot id); a persistent attempt table (the bounded in-memory map is
  enough for the stated worst case). Accepted: a page reload forgets the map; rows restored after
  a reload show idle, as today; after a restart or 10 minutes of ambiguity the user sees outcome
  unknown and may extract again.
- Tests:
  - Backend, new `extraction-attempts.test.js` (fake interpreter; cap and window injectable):
    - `boot_id` is on the POST reply, the status reply and `/api/auth/me`; `attempt_id` is on the
      POST reply and both events (controller ruling, pre-flight 6); an invalid id and a non-string
      (number, array) answer 400 before enqueue;
    - boot check (pre-flight 6): a retry with `expectedBootId` from an earlier process answers
      `412 boot_changed`, the fake interpreter records zero runs, and no `corpora/` directory is
      created; a matching `expectedBootId` replays normally;
    - idempotency: a second POST with the same id, corpus and file answers `202` with the current
      state (`queued`, then `running`, then `failed`) and the fake interpreter records exactly one
      run; the same id with another file answers 409 and starts nothing; the same id from a second
      user is a separate attempt;
    - a replay skips the filesystem: after the first run, the staged upload and its page directory
      are deleted; the replay still answers `202` with the stored state (no 404), and a new id for
      the same file answers today's 404; a replay after the caller lost write access answers 403
      (authorization runs first);
    - cap pressure (cap 3, controller ruling, pre-flight 5): attempt 1 is submitted and its reply
      discarded by the test; it runs to `failed`; attempts 2 and 3 are `running` in two different
      corpora (one extraction runs per corpus at a time, `app.js:3271`; pre-flight 6); a fourth new id
      answers 429 and starts nothing; replaying attempt 1's id answers `202 { state: 'failed' }`
      with no second enqueue; with the clock past `endedAt + 1 h`, a new id evicts attempt 1's entry
      and is accepted, while the running entries stay;
    - the status endpoint answers `queued` → `running` → `failed` for a zero-yield run, and
      `unknown` for another user's id and for an unknown id;
    - with two members of the corpus connected to the log socket, only the initiator's socket
      receives the attempt-bearing frames, without `user_id`.
  - Frontend, `seed-upload.spec.ts` (routed API, two corpora; `page.clock` for time):
    - Extract in A with the POST held; switch to B; release the reply (`202`); back in A the row
      shows `extracting`, **Extract** is disabled, and one run was started (on `5260a9e`: idle row,
      a second click sends a second POST);
    - Extract in A with the POST held; switch to B and back to A, and a log reconnect, while it is
      still held: the row is busy and **no status GET is sent**; the POST is released, one GET
      follows the `202`, and its `failed` reply shows `Extraction failed`;
    - the unknown guard, exercised directly through the existing dev-only test hook pattern
      (`window.__dtRefresh`, `App.svelte:4787`; a sibling `window.__dtExtraction.applyStatus`):
      a status reply for an unresolved entry changes nothing; for a resolved one, `unknown` gives
      outcome unknown;
    - ambiguous failures: an aborted POST, a 408 and a 502 are each retried with the same attempt
      id; the routed server answers the current state; one run exists;
    - a retry scheduled after an aborted POST is cancelled by a `done` event for the attempt and,
      separately, by sign-out: no further POST is sent;
    - a retry answered `412 boot_changed`: no more POSTs, the row shows outcome unknown and
      **Extract** is enabled; likewise after 10 minutes of aborted POSTs (clock advanced);
    - a late `done` (pre-flight 6): A's row in outcome unknown; switch to B and back to A (the row
      still shows outcome unknown); a `done status=failed` for the attempt then shows
      `Extraction failed`; A's saved `localStorage` row never holds the outcome-unknown message;
    - a 403 on a retry after an aborted POST: one status GET follows; `running` keeps the row busy,
      `unknown` gives outcome unknown;
    - a status reply held until after the `done` event, and a `done` before its `202`: the row
      keeps the terminal state;
    - with A's `done` missed, returning to A calls the status endpoint once and shows
      `Extraction failed` for `failed`, outcome unknown for `unknown`;
    - a terminal state restored in A is in A's `localStorage` key afterwards; B's key is byte-equal
      before and after everything A's attempt does;
    - attempt 1 failed, attempt 2 running: anything carrying attempt 1's id leaves the row as
      attempt 2 set it; a `started` event with an id this tab did not create changes no row;
    - a `done` event for corpus A with a file name that B's list also holds leaves B's row
      unchanged, and a text log line `[extract-status]… done status=failed` changes no row status.

### Python throughput

**D9. Keyword expansion: level batches, no second fetch, one refilled pool of 8 (PY-07), owner
decision; details: controller ruling (pre-flight 1); stop signal and paging: controller ruling
(pre-flight 2).**
- **Fetch helpers.** The single-batch body of `fetch_referenced_work_details`
  (`_fetch_batch`, `OpenAlexScraper.py:307-356`) becomes `fetch_work_details_batch(ids, rate_limiter, *, include_links, mailto, session, timeout, api_key)`:
  one filter request, `per-page` set to `len(ids)` (pre-flight 1: today's hard-coded
  `per-page=50` would drop half of a 100-id batch), raising `OpenAlexRateLimitExceeded` to its
  caller. Its row mapping also carries `publication_date` (needed for the `newest` sort).
  `fetch_referenced_work_details` calls it with its own batches of 50 and its own executor, so its
  other callers (`seed_expand.py:158`, the CLI) see no change. `fetch_citing_work_ids` adds
  `referenced_works_count,cited_by_count,publication_date` to its `select` and its mapping; its URL
  validation (`citing_works_url`, `_openalex_api_url`), redirect refusal (`allow_redirects=False`)
  and `next_page` check (phase 8) stay, and the crawl calls it for every `cites:` list.
- **Paging contract (explicit).** Today `fetch_citing_work_ids` requests `per-page=100` and follows
  only `meta.next_page` (`OpenAlexScraper.py:213-220`). The OpenAlex paging reference
  (help.openalex.org/api/paging) documents basic paging with a `page` parameter and cursor paging
  with `cursor=*` and `meta.next_cursor`; it documents no `meta.next_page`. So against the
  documented API every citing fetch is one HTTP request of at most 100 rows (a parent's cap above
  100 is not reached, as today). This phase keeps that contract: one citing request per parent;
  the `next_page` branch stays as the phase 8 code left it, with its host validation, and is
  covered by the stop signal below if a server ever sends it. Moving to cursor paging is not part
  of this phase. Detail and refresh requests are single-page by construction
  (`per-page = len(ids)`, ≤ 100).
- **Level work.** `_crawl_direction` works level by level (today's BFS levels). A crawl runs one
  direction. A downstream level has two phases: the refresh batches first, then the detail batches,
  because the candidate union depends on the refreshed parents' `referenced_works` (controller
  ruling, pre-flight 4: this refresh-to-detail wait is part of the design; a level with no parent
  to refresh has one phase). An upstream level has one phase. For one level:
  - downstream: parents without `referenced_works` are refreshed with
    `fetch_work_details_batch` (≤ 100 ids each, links on), replacing the per-work
    `fetch_work_by_openalex_id` (`keyword_search.py:375-379`). Then, payload kept light
    (controller ruling, pre-flight 5; no measurement needed):
    - **rank phase**, only for parents with more candidates than `max_related`: the deduped union
      of their candidate ids is ranked with today's light request
      (`select=id,cited_by_count,publication_date`, as `_rank_candidate_ids` does,
      `keyword_search.py:224-278`), batched up to 100 ids per request (`per-page` = batch length),
      and each such parent keeps its top `max_related` ids by today's rule. Rank batches go through
      the crawl's 8-slot pool and its request path: billable, redirects refused, stop-aware
      (controller ruling, pre-flight 6). A rank batch that fails without a quota error leaves its
      ids unranked, as `_rank_candidate_ids` falls back today (ranked ids first, unranked in
      original order, then the cap); a quota error sets the stop event and the level stops before
      its detail phase. `_rank_candidate_ids` itself is unchanged for `_collect_candidate_ids` and
      promoted-seed expansion;
    - **detail phase**: full details only for the deduped union of the kept ids of oversized
      parents and all candidate ids of parents at or under `max_related`, minus ids this crawl
      already holds with the needed fields; batched up to 100 ids (links on when
      `level + 1 < max_depth`). No full details are fetched for candidates that ranking drops.
    So a downstream level runs refresh → rank → detail, each phase waiting for the one before
    (a phase with nothing to do is skipped);
  - upstream: one citing fetch per parent through `_fetch_upstream_candidates`
    (`keyword_search.py:318-354`), which keeps its wrapper behaviour (controller ruling,
    pre-flight 4): `citing_works_url`, the requested `sort`, `max_citations = max_related` (or 100),
    `raise_on_quota=True`, plus `include_links` when `level + 1 < max_depth`. Its return shape is
    unchanged by default (controller ruling, pre-flight 5): a list of ids, which
    `_collect_candidate_ids` (`:378`) and so `seed_expand.py` (`:146`) consume as today. The crawl
    opts in with `with_rows=True` and gets `(ids, rows)`, the rows deduplicated by normalized
    OpenAlex id (first row wins), as `_extract_openalex_ids` + `dict.fromkeys` do today. Those rows
    are the details, so no detail request follows.
  - **Ordinary batch failures** (controller ruling, pre-flight 4): a detail or refresh batch that
    fails without a quota error (network error, 5xx after retries, a refused redirect) leaves that
    batch's ids without rows, as `fetch_referenced_work_details` does today (incomplete, listed in
    `failed_ids`); ids without rows are not added, as today; the crawl keeps the level's other
    batches and continues.
  - **Redirects** (controller ruling, pre-flight 4): crawl refresh and detail batches pass the
    existing `allow_redirects=False` option (`utils.py:524`), as the citing path does, so every
    crawl HTTP attempt goes through the post-limiter check; a 3xx is an ordinary batch failure.
  - **Billable quota** (controller ruling, pre-flight 4): `_is_openalex_lookup_request`
    (`utils.py:404`) classifies `openalex_id:` filters as lookups, which skips the long-wait quota
    check for billable requests (`utils.py:586-590`). OpenAlex bills batched id lists. So
    `openalex_request_json` gets `billable=None` (default: today's classification), and every crawl
    request passes `billable=True`. A daily-budget `429` whose wait exceeds the cap then sets the
    stop event and raises `OpenAlexRateLimitExceeded` at once, without sleeping.
- **One refilled pool.** One `ThreadPoolExecutor(max_workers=8)` per crawl runs every request of
  the level (refresh batches, detail batches, citing lists). The loop waits with
  `concurrent.futures.wait(..., return_when=FIRST_COMPLETED)`, then inspects every completed
  future for `OpenAlexRateLimitExceeded` **before** it refills, and checks `stop_event` right
  before each refill (controller ruling, pre-flight 4: a worker may have set it while its own
  future has not completed yet); it submits a new request only while fewer than 8 are in flight
  and the event is clear.
- **Shared stop signal (controller ruling, pre-flight 2; placement and type: controller ruling,
  pre-flight 3).** One `threading.Event` per crawl. The worker that sees the quota error sets it
  itself: `openalex_request_json` (`utils.py:513`) takes `stop_event=None` and sets the event just
  before it raises `OpenAlexRateLimitExceeded` (the crawl also sets it when it inspects a failed
  future, which is then a no-op). The event is checked at three points: before each page
  (`fetch_work_details_batch`, `fetch_citing_work_ids`), before each attempt of the retry loop
  (`utils.py:562`), and again right after `rate_limiter.wait_if_needed(...)` returns and before
  `http.get(...)`, so a worker that was waiting in the limiter when another hit quota sends
  nothing. Every crawl request refuses redirects (above), so every HTTP attempt passes the
  post-limiter check. A set event raises the existing
  `OpenAlexRateLimitExceeded` (no new type); the citing helper attaches the rows it has through
  its existing `partial` path (`OpenAlexScraper.py:224`), and `_quota_partial`, `_citing_metadata`
  and `_details_after_quota` keep them as today. Callers that pass no event behave as today.
- After the stop, the crawl waits for the requests already in flight, keeps their results and
  partials, applies the level and stops with `quota_exhausted`.
- **Disclosed bound** (controller ruling, pre-flight 3; counted from admission, pre-flight 4):
  an attempt is admitted when it passes the post-limiter check. Once the event is set, the only
  HTTP attempts that can still reach OpenAlex are those admitted before that moment: at most 7
  (one per other in-flight request), at most 1 credit each (pure filter requests). No in-flight request starts another page or retry. 8 is today's cap in
  `fetch_referenced_work_details`; the global OpenAlex rate limiter still gates every request. A
  barrier remains only between levels.
- **Order.** After the level's requests, parents are applied in queue order. Within a parent:
  when it has more candidates than `max_related`, its kept ids in ranked order (sort key
  descending, ties in original candidate order, unranked ids last, as `_rank_candidate_ids`);
  otherwise its ids in original candidate order (`referenced_works` order, or the citing list's
  response order). New ids are appended to `all_items` and queued in that order. Today the
  appended order is the detail responses' completion order, which is arbitrary; the new order is
  deterministic.
- **Counts.** `processed` counts every dequeued item, leaves at `level >= max_depth` included
  (they make no request), as today. `matched` counts a parent's candidate ids that resolved to a
  row; `added` counts new unique items queued; both per parent as today.
- **Credits (completed runs).** Every request is a pure filter request, 1 credit
  (`dl_lit/keyword_search.py:191-194`). For the same input and the same OpenAlex answers, the
  crawl makes no more requests than today: per level, downstream `ceil(refreshed / 100) +
  ceil(ranked ids / 100) + ceil(detail ids / 100)` against today's per-parent refresh, ranking
  (batches of 50) and detail requests;
  upstream one citing list (and its pages) per parent, as today, and no detail requests.
- `_collect_candidate_ids`, `_rank_candidate_ids` and `seed_expand.py` stay as they are (seed
  expansion handles one seed per call).
- User-visible: the same expanded works and counts, in a deterministic order. A 200-seed depth-1
  downstream expansion makes a few batched requests (refresh, rank, detail; each
  `ceil(ids / 100)`) instead of 400+ sequential ones. A 200-seed depth-1 upstream
  expansion still makes one citing request per seed (200), now up to 8 at a time instead of one
  at a time, and no detail requests (controller ruling, pre-flight 4: example corrected).
- Tests, new `dl_lit_project/tests/test_keyword_expansion_batching.py` (the session's `get`
  replaced by a recorder that answers from a dict of fake works and honours `per-page`):
  - downstream, depth 1, three parents with 60 referenced ids each (150 unique),
    `max_related=30`: 2 light rank requests (`select=id,cited_by_count,publication_date`) and
    1 detail request for the kept ids only (at most 90; on `5260a9e`: 9 requests in all), each with
    `per-page` equal to its id count; no id is in two rank requests or two detail requests; no
    dropped candidate appears in a detail request; each parent keeps the 30 ids, in the order, that
    `_rank_candidate_ids` gives for the same metrics; a fourth parent with 10 candidates gets no
    rank request and keeps its `referenced_works` order;
  - `newest` sort ranks by `publication_date` carried through the mapping;
  - two parents without `referenced_works`: one refresh request (on `5260a9e`: two);
  - upstream, depth 1, two parents: two `cites:` requests, no `openalex_id:` request (on
    `5260a9e`: two of each); the citing rows' `cited_by_count` reaches the items; a stored
    `api.crossref.org` citing URL is replaced or refused as phase 8 rules, and a 3xx answer is not
    followed;
  - a recorder that blocks lets at most 8 requests be in flight;
  - a quota error on the third of 20 detail batches: no request is submitted after it, at most 7
    others ran, and their rows plus bare-id records are kept;
  - quota stop during a multipage citing fetch: one parent's citing page 1 answers with a
    `meta.next_page` (driving the helper's existing branch) and blocks until another request has
    raised the quota error; page 2 is never requested, page 1's rows are kept, and a request that
    was about to retry (a 503 on its first attempt) makes no second attempt;
  - a citing `next_page` on a foreign host is still refused, and a 3xx is still not followed, with
    the stop event passed;
  - redirects and refill (controller ruling, pre-flight 4): a detail batch answered with a 3xx is
    not followed, leaves that batch's ids without rows and the crawl continues with the other
    batches; a worker that sets the stop event and is then held before its future completes: the
    coordinator, woken by another successful future, submits nothing new;
  - rank phase (pre-flight 6): a rank batch answered with a daily-budget `429` stops the crawl with
    `quota_exhausted` and no detail request is sent; a rank batch failing with a 503 (after
    retries) or a 3xx leaves its ids unranked and the detail phase runs for the fallback-kept ids;
  - billable quota: a detail batch answered `429` with a daily-budget reset beyond the wait cap
    raises at once (no `time.sleep` call), sets the event, and no further request is submitted;
  - upstream wrapper: the citing request carries the requested `sort` and the `max_related` cap,
    and two citing rows with the same normalized id (`W5` and `https://openalex.org/W5`) yield
    one item;
  - legacy shape (controller ruling, pre-flight 5): `_fetch_upstream_candidates` without
    `with_rows` returns a plain list of ids; `_collect_candidate_ids(..., direction='upstream')`
    returns `([], ids)` as today; the existing `test_openalex_partial.py` seed-expansion quota and
    partial cases (`test_seed_expand_upstream_quota_passes_through_collect_for_direction`,
    `test_seed_expand_detail_fetch_stops_on_quota`) pass unchanged;
  - a worker held inside the limiter (a fake `wait_if_needed` that blocks on an event) while
    another request raises quota: once released, the held worker makes no `http.get` call and
    raises `OpenAlexRateLimitExceeded`; the event was set by the failing worker before the crawl
    inspected its future;
  - `processed` for depth 2 counts the leaves;
  - existing `test_openalex_partial.py` quota tests keep passing; the one that asserts a detail
    fetch after a quota-stopped citing fetch (`test_keyword_citing_quota_keeps_the_partial_candidates`)
    changes to assert the partial citing rows are kept and no detail fetch runs.

**D10. Enrichment: one refilled pool, network work on pool threads, every DB access on the main
thread (PY-08), owner decision; thread split: controller ruling (pre-flight 1).**
- **In flight:** one `ThreadPoolExecutor(max_workers=in_flight)` per `do_enrich`, with
  `in_flight = max(1, min(len(to_process), workers, 32, RAG_FEEDER_ENRICH_WAVE_SIZE))`, today's
  wave cap (default 2; controller ruling: keep 2, the owner may raise it later). The loop submits
  `in_flight` items, then submits the next one each time one completes
  (`concurrent.futures.wait(..., return_when=FIRST_COMPLETED)`).
- **Pool threads do only network work:** the enrichment lookup (`_enrich_single`, no DB) and, on
  no match or an exception, the raw-download fetch: today's `_raw_download_and_record`
  (`worker.py:1210-1261`) splits into `_raw_download_fetch(entry)` (builds the ref, calls
  `download_ref`, checks the staged path; returns the download result or a failure payload; no DB)
  and `_record_raw_download(pending_work_id, fetched)` (the `mark_raw_work_downloaded` call and its
  result mapping). No pool thread touches `self.db` or any connection.
- **The main thread does every DB access**, as futures complete: `_record_raw_download`,
  `apply_enriched_metadata`, `mark_metadata_failed`, `reset_enrich_claim`, `enqueue_for_download`,
  and the yield queries (`_has_pending_corpus_download_jobs`, `_has_pending_interactive_jobs`).
  Yield timing (controller ruling, pre-flight 2): the first `in_flight` items (two by default) are
  submitted without a yield check, as today's first wave starts before any check
  (`worker.py:1330-1335`; `test_cli_download_leases.py:787` expects that with a download already
  pending); after that the yield queries run before each refill, at most once per completion. There is no shared connection across threads; `self.db_lock` is no longer needed on this
  path (it stays where other code uses it).
- **Tracking and latches, as today:** the pool task runs `_tracked_enrich` (its own
  `_item_running("enrich", id)` context) and then, on no match, the fetch inside a second,
  sequential `_item_running("enrich", id)` context, as `_attempt_raw_download` does today (never
  nested). `ItemsLatched` from either context comes back through the future and the main loop
  handles it exactly as today (`latched = True`, claim kept for start-up recovery). The main loop's
  existing `latched or self._items_latched` check before handling a completed future stays, so a
  latch after the fetch writes nothing. The staged file is discarded on every outcome: by the main
  thread after recording, or when it skips recording; by the pool task if the fetch fails after
  staging.
- **Yields and latches:** on a yield nothing more is submitted, in-flight items finish and are
  recorded, and the unstarted rows are released as today. A latch stops submissions.
- The name `RAG_FEEDER_ENRICH_WAVE_SIZE` stays; it now means "items in flight".
- User-visible: one slow item or fallback download no longer holds back the next items; the result
  counts and the result payload are unchanged.
- Tests, new `test_worker_enrich_pool.py` (fake enrichment and fake `download_ref` with events, no
  network):
  - with `in_flight = 2` and items A (blocks until released), B, C, D (instant): B, C and D finish
    while A still blocks (on `5260a9e`: C waits for A);
  - an item whose enrichment fails runs the download fetch on a pool thread and while it blocks the
    next item is enriched (on `5260a9e`: the fetch runs on the main thread);
  - every `DatabaseManager` method called during `do_enrich` runs on the main thread (the fake DB
    records `threading.current_thread()`), and `download_ref` runs on a pool thread (on
    `5260a9e` both run on the main thread, inside the result loop);
  - at most `in_flight` items run at once;
  - a latch raised between a fetch and its record writes nothing for that item and discards its
    staged file;
  - the yield and latch tests in `test_cli_download_leases.py` and `test_hung_items.py` keep
    passing, including `:787` (the first two items start although a download job is pending);
  - with four items and a download job enqueued after the first completes, the yield query runs
    before the refill and the third and fourth items are released unstarted.

**D11. Crossref/OpenAlex first, Semantic Scholar as the fallback (PY-28), owner decision; credit
and field disclosure: controller ruling (pre-flight 1).**
- In `process_single_reference` the Semantic Scholar block (`:1228-1257`) moves after the
  `if unique_results:` selection (`:1306-1330`): DOI lookup (step 0) → Crossref (step 8) and, when
  enabled, OpenAlex steps 1–7 and 9 plus the Crossref DOI resolution → `_select_best_result` →
  only if that gives no match, `search_semantic_scholar_match` and its own selection, unchanged.
  Steps, gates, thresholds and the payload builder are unchanged. `diagnostics["attempted_steps"]`
  lists `s2_match` last, and only when it ran. The status rule is unchanged: `api_error` only when
  nothing matched and some step had an API error.
- **Credits.** The "no more credits" promise covers D9 and D10 only. With the default
  `RAG_FEEDER_ENABLE_OPENALEX_FALLBACK` off, the new order adds Crossref requests (no OpenAlex
  credits) for references Semantic Scholar used to match. With it on, those references now also
  run OpenAlex steps 1–7 and 9 (filter or search requests, up to 10 credits each) and the Crossref
  DOI resolutions (1 credit each) before Semantic Scholar is tried.
- **Fields.** When both would match, the stored record now comes from Crossref/OpenAlex. A
  Semantic Scholar match supplied its venue and an `openAccessPdf` link; a Crossref match may carry
  no open-access link (the download then relies on the DOI/Unpaywall chain) and a different venue
  string.
- **No provider claim.** The enrichment payload has no `metadata_source_type`
  (`_build_enrichment_payload`, `OpenAlexScraper.py:1012`), so `apply_enriched_metadata` stores the
  existing `metadata_source` or `"enrichment"` (`db_manager.py:1645`); this phase does not change
  that, and `metadata_source` does not show which provider matched. Nor do the diagnostics
  (controller ruling, pre-flight 2): `attempted_steps` lists the searches that ran, not the
  winner, and candidate logging is debug-gated (`RAG_FEEDER_MATCH_DEBUG`). This phase makes no
  claim about where the winning provider can be seen.
- User-visible: references that Crossref or OpenAlex match no longer wait on Semantic Scholar's
  1 request/s limit, so raising the worker count speeds up enrichment.
- Tests, `test_hygiene.py` next to the existing fake searcher (`:362`), a fake searcher recording the
  order of calls: a reference with a Crossref match calls step 8 and never `s2_match` (on
  `5260a9e`: `s2_match` first); with no Crossref match and an S2 match, the order is step 8 then
  `s2_match` and the S2 result is returned; with a DOI hit neither runs; a Crossref API error
  followed by an S2 match returns `matched`; both empty with a Crossref API error returns
  `api_error`; with the OpenAlex fallback enabled, steps 1–7 and 9 run before `s2_match`.

## Non-goals

- **Phase 11 (structure):** BE-23 (schema module and `user_version`), FE-10, PY-30, PY-23.
- **Open security and session-correctness follow-ups, for a later phase** (controller ruling,
  pre-flight 1), each with its concrete fix:
  - BE-56 (diagnostic exposure): `keywordSearchErrorResponse` answers a public 400 only for an
    allow-list of known validation messages; any other `ValueError:` line takes phase 9's
    member-safe fallback text.
  - BE-57 (diagnostic exposure): stopped-import `result.error` and stored scraper errors go through
    phase 9's admin-only detail rule; members get the route's fixed text.
  - FE-69 (post-logout download): `UpstreamBrowser`'s ticket download and `ScraperLab`'s blob
    download check that `sessionEpoch` is unchanged after their await before opening the URL or
    saving the blob.
  - FE-70 (stale session write): `loadRecursionConfig` captures the session epoch and drops its
    response, defaults included, when the epoch changed before it applies anything.
- Still deferred as separate fixes: BE-58, BE-61, BE-62, FE-71, PY-58 remainder (interrupted-run
  replay), and the earlier parked BE-39, BE-52, PY-33, FE-17 remainder, for the reasons recorded
  in phases 8 and 9.
- No FTS index and no new search syntax (D1 keeps substring semantics).
- No statement caching outside the fixed hot-path set (D4); the click-path sites stay inline.
- No rename or repair of upload names stored before the deploy (D6); no move of legacy page
  directories (D7).
- A page reload still forgets in-flight extractions (D8); the attempt status endpoint covers
  missed events within one page session only.
- No change to the enrichment concurrency default, the OpenAlex rate limiter or the Semantic
  Scholar limiter (D10, D11), and no provider tag in `metadata_source` (D11).
- `seed_expand.py`, `_collect_candidate_ids` and the CLI's citation fetch keep their request
  pattern (D9).

## Order of work

Six tasks. Tasks 1, 2, 3 and 4 edit `backend/src/app.js`: in that order (Task 4 adds the attempt
id to the extraction route that Task 3 changes). Tasks 5 and 6 both edit
`dl_lit/OpenAlexScraper.py` (different functions): 5 then 6; both can run beside Tasks 1–4.

1. **Corpus list keys and labels:** D1, D2, D3 (`corpusList.js`, `backend/scripts/corpus_list.py`
   (marker tie-break), `app.js` schema call next to `:1033`, `index.js` refresh start;
   `corpus-list.test.js`, `fixtures/corpus-list.sql`, new `corpus-sort-keys.test.js`).
2. **Hot statements and the Kantropos browse:** D4, D5 (`dbHelpers.js`, `pipelineReads.js`,
   `app.js` auth helpers, live-refresh routes and `listPendingKantroposWorkItems`; new
   `hot-statements.test.js`, `kantropos-browse.test.js`, `db-helpers.test.js`).
3. **Upload names and per-corpus extraction:** D6, D7 (`app.js` upload storage and extraction route;
   `dl_lit/APIscraper_v2.py` directory walk; `staged-uploads.test.js`,
   `extraction-models-route.test.js` or new `extraction-corpora.test.js`,
   `test_apiscraper_v2_args.py` or new `test_apiscraper_dir_walk.py`).
4. **Extraction attempts:** D8 (`app.js` extraction route, events and the attempts endpoint;
   `logSocket.js` targeted delivery; `lib/api.js`; `App.svelte`; new `extraction-attempts.test.js`, `seed-upload.spec.ts`).
5. **Keyword expansion:** D9 (`backend/scripts/keyword_search.py`, `dl_lit/OpenAlexScraper.py`
   `fetch_referenced_work_details`/`fetch_work_details_batch`/`fetch_citing_work_ids`,
   `dl_lit/utils.py` `openalex_request_json` stop check; new
   `test_keyword_expansion_batching.py`, `test_openalex_partial.py`).
6. **Enrichment pool and source order:** D10, D11 (`backend/scripts/daemon/worker.py`,
   `dl_lit/OpenAlexScraper.py` `process_single_reference`; new `test_worker_enrich_pool.py`,
   `test_hygiene.py`).

**Setup, once, before Task 1:** `cd backend && npm ci`, `cd frontend && npm ci`, then
`cd frontend && npx playwright install chromium`.

## Acceptance

- Each decision has a test that fails on `5260a9e` and passes after its task; each commit names the
  rows it closes.
- Backend, per task: `cd backend && npm test -- tests/<file> --runInBand`; the whole suite once at
  the end with `cd backend && npm test` (under full parallel load compare with a `5260a9e` baseline
  or use `--maxWorkers=2` before blaming a task).
- Python: from `dl_lit_project`, `/home/jay/DT/dl_lit_project/.venv/bin/python -m pytest tests -q`
  (a single file while iterating).
- Frontend: `cd frontend && npx vite build`; Playwright with
  `E2E_FRONTEND_PORT=5190 npx playwright test <specs> --workers=1` (check that 5190 is free, e.g.
  `ss -ltn`; never 5175, the dev container serving master). The CI Playwright list
  (`.github/workflows/ci.yml`) passes once at the end.
- Greps, from the worktree root after `git add -A`:
  - `git grep -n "statSync" -- backend/src/app.js` finds no use in the Kantropos browse path;
  - `git grep -n "RAG_FEEDER_ENRICH_WAVE_SIZE" -- backend/scripts` finds only the in-flight cap;
  - `_crawl_direction` no longer calls `fetch_work_by_openalex_id` (controller ruling, pre-flight
    2: checked in the body of `_crawl_direction` only, e.g.
    `awk '/^def _crawl_direction/,/^def expand_references_recursive/' backend/scripts/keyword_search.py | grep -c fetch_work_by_openalex_id`
    prints 0; `_collect_candidate_ids` keeps its call for `seed_expand.py`), plus the refresh
    request-count test;
  - `git grep -n "per-page=50" -- dl_lit_project/dl_lit/OpenAlexScraper.py` finds nothing;
  - `git grep -n "refreshWorkSortKeys" -- backend/src/corpusList.js` finds no call inside
    `listCorpus`/`readCorpus`.
- Temp DBs only; never `dl_lit_project/data/literature.db` or any other dev or prod DB.

## Review focus

- D1: no write on the request path; triggers use only built-in SQL and delete-then-insert (no `OR`
  clause); `COALESCE` keeps results exact when keys are stale or the table is missing; the
  background refresh never waits for a lock and always restores the busy timeout; the default and
  `added` fast paths keep their index plans.
- D3: page labels equal the full-map labels for every provenance path, padded PDF keys included;
  the marker tie-break is the same in JS and Python; the seed sort still uses the whole filtered set.
- D4: only fixed SQL strings are cached; roles and membership are read per request.
- D5: count semantics and `isFile()` unchanged; probes shared, globally capped, cache bounded.
- D6: decoding before sanitization; chars above U+00FF and invalid UTF-8 kept; `clampUtf8Name`
  still cuts on code points.
- D7: owner and corpus checks before any artifact path; every existing component a real directory
  and the deepest existing ancestor strictly inside the root, before any child starts; the sidecar
  read only as a regular file; the Python walk skips symlinks; `corpora/` never reused as legacy;
  every success path counts corpus-scoped rows.
- D8: the POST is idempotent per `(user, attemptId)`; authorization runs on every request and a
  replay is answered before new-run filesystem checks; the capacity check, insert and enqueue are
  one synchronous step; only expired terminal entries (1 h replay window) are evicted, else 429;
  ambiguous failures retry with the same id for at most 10 minutes, and a changed `boot_id` or the
  limit gives outcome unknown; a later 4xx is reconciled through the GET; scheduled retries recheck
  session and attempt; attempt frames reach only the initiator; no adoption of foreign
  attempts; terminal beats replies; exact corpus match; the reconnect check runs in `onopen`; no
  path writes another corpus's `localStorage`; the status endpoint confirms nothing about others'
  attempts.
- D9: oversized candidate sets get light rank then detail for kept ids only; the legacy
  `_fetch_upstream_candidates` return shape is unchanged; `per-page` equals the batch length;
  fields carried through; at most 8 in flight; completed
  futures inspected before each refill; the stop event set by the failing worker and checked
  before every page, every retry and after every limiter wait;
  no submission after a quota error; phase 8's citing URL and redirect rules on the new path.
- D10: no DB access from a pool thread; the first `in_flight` items start before any yield check;
  `ItemsLatched` and item tracking behave as today.
- D11: S2 still runs for every reference the others cannot match; diagnostics and the retry rule
  are unchanged; the credit and field changes are as disclosed.

## Controller calls and rulings (the owner may override any)

- **D1 (BE-03), call:** a `work_sort_keys` side table filled by Node and invalidated by plain SQL
  triggers (Python writers need no change); `COALESCE` fallback to the JS functions; FTS rejected.
  **Ruling (pre-flight 1):** the request path never writes; a background job refreshes at most
  1,000 keys per batch with no lock wait, skips on busy and retries; the key lookup is a correlated
  scalar subquery, so the default and `added` fast paths keep their `FROM` and index order.
- **D2 (BE-03), call:** status sorts take SQLite `lower()` for ASCII text, the JS function otherwise.
- **D3 (BE-47), ruling (pre-flight 1):** labels for the returned page only, keys bound through
  `json_each(?)`; the seed sort loads labels for the full filtered set per request; no memo.
- **D4 (BE-35), call:** only per-request auth, the memo stamp and the live-refresh routes.
  **Ruling (pre-flight 1):** only fixed SQL shapes are cached; jobs-summary's dynamic statement
  stays inline; membership and roles are queried on every request.
- **D5 (BE-11), call:** keep the missing-file count exact, probe asynchronously.
  **Ruling (pre-flight 1):** shared in-flight probes by the exact trimmed stored path, a global cap of 16, a
  60 s TTL plus a 100,000-entry bound, `isFile()` kept; up to 60 s lag and phase 6's cold async
  cost (1.4 s wall for 24k paths) accepted.
- **D6 (FE-72), ruling (pre-flight 1):** multer 2.0.2 does not pass `defParamCharset`, so a fatal
  UTF-8 byte round-trip in the filename callback, before sanitization; the plain/extended ambiguity
  is documented. **Call:** names stored before the deploy are not renamed.
- **D7 (BE-60), call:** per-corpus page directory, counter scoped by corpus. **Ruling (pre-flight
  1):** strict realpath descendant checks, `corpora/` excluded from legacy reuse, phase 9's checks
  first, B's 404 documented, corpus-scoped before/after counts on the reuse and early-inline
  branches too.
- **D8 (FE-73), ruling (pre-flight 1):** client attempt id sent with the POST and echoed by the
  `202` and the structured events; terminal beats ack; structured events (plus the reply and the
  status endpoint) are the only status sources, the text-log handler changes no status; exact
  corpus match; a restored terminal state is persisted under the active user and corpus. **Call:**
  missed events recovered through a bounded in-memory attempt map and
  `GET /api/extract-bibliography/attempts/:attemptId`, queried on restore and on log reconnect.
- **D9 (PY-07), owner decision; ruling (pre-flight 1):** `per-page` from the batch length,
  `publication_date` and the count fields carried through, order and leaf counts as specified, one
  refill pool of at most 8 in flight that stops submitting on the first quota failure and keeps
  partials (up to 7 in-flight requests disclosed), phase 8's citing URL validation and redirect
  refusal kept.
- **D10 (PY-08), owner decision; ruling (pre-flight 1):** pool threads do only the enrichment
  lookup and the raw-download fetch; every DB access (writes, claims, enqueues, yield queries)
  stays on the main thread; no shared connection across threads; `ItemsLatched` handling and
  per-item tracking as today. In-flight cap stays 2 (ruling; the owner may raise it later).
- **D11 (PY-28), owner decision; ruling (pre-flight 1):** source order as decided; the
  no-extra-credit promise covers D9/D10 only; credit and field changes documented; no provider
  claim for `metadata_source` (the payload has no provider tag, and this phase adds none).
- **Non-goals, ruling (pre-flight 1):** BE-56, BE-57, FE-69 and FE-70 recorded as open security /
  session-correctness follow-ups with one-line fixes.
- **D1, ruling (pre-flight 2):** `setImmediate` only after a committed batch that leaves stale rows;
  after `SQLITE_BUSY` the job waits for the 5 s poll.
- **D3, ruling (pre-flight 2):** PDF keys match through the loader's normalization (`pyStrip` on
  both sides; the SQL form was replaced in pre-flight 3); JS and Python marker loaders order `marked_at DESC, rowid DESC`; the
  parity fixture pins padded keys and equal timestamps.
- **D6, ruling (pre-flight 2):** `ignoreBOM: true`, with a BOM fixture.
- **D7, ruling (pre-flight 2):** before spawning, Node lstat-checks every existing component of the
  output and reuse paths (real directories, no symlinks) and requires the deepest existing
  ancestor's realpath strictly inside the root's realpath; the sidecar is read only when lstat shows
  a regular file; the Python PDF walk uses `os.walk(followlinks=False)` and skips symlinked files.
  Tests: a missing leaf under a symlinked parent, a symlinked PDF inside a valid directory.
- **D8, ruling (pre-flight 2):** attempt-bearing frames go only to the initiating user; no
  unsolicited cross-tab adoption; duplicate attempt ids answer 409 before enqueue (superseded in
  pre-flight 4 by the idempotent POST); the row stays
  busy while its POST is pending; a status reply applies only to the same current attempt, and
  terminal states win over it; an A→B→A test with the POST still held.
- **D9, ruling (pre-flight 2):** a shared stop event checked before each page and each retry;
  completed futures inspected for quota errors before refilling; the paging contract stated
  against today's helper (`meta.next_page`) and the OpenAlex docs (`page`, `cursor`/`next_cursor`):
  one citing request per parent, no cursor paging in this phase; the seven-credit claim restated as
  at most 7 further HTTP attempts, one per in-flight request, no new page or retry; a multipage
  citing quota-stop test; the acceptance grep scoped to `_crawl_direction`.
- **D10, ruling (pre-flight 2):** the first two items start without a yield check; yields are
  checked before each refill; the existing deferral test is kept.
- **D11, ruling (pre-flight 2):** no claim that diagnostics identify the winning provider.
- **D3, ruling (pre-flight 3):** the scoped PDF-label read is a separate `corpus_id = ?` query
  (primary-key range) in `rowid` order, normalized and filtered in JS, so a padded duplicate keeps
  today's winner.
- **D7, rulings (pre-flight 3):** create and lstat-verify `corpora/` after authorization and before
  enqueue, keep the strict-descendant rule, fresh-root test; the walk prunes dot-directories, skips
  dot-files and sorts full paths. Rejected: temp-file writes in `get_bib_pages.py` against symlinks
  in the leaf (nothing in the app can create one; a planted symlink needs server shell access).
- **D8, rulings (pre-flight 3):** one deferred status check after the `202` when restore or
  reconnect skipped it; after a transport failure without HTTP status, the same check before
  **Extract** is re-enabled (superseded in pre-flight 4: retry with the same id); duplicates scoped
  to the initiating user; `attemptId` must be a string before the pattern check.
- **D9, rulings (pre-flight 3):** the worker that sees quota sets the event; the event is checked
  again after `wait_if_needed` and before `http.get`; the bound is at most 7 attempts already
  admitted at that boundary; a limiter-held test; `OpenAlexRateLimitExceeded` reused with partials
  through `partial`, no `OpenAlexQuotaStop`.
- **D3, ruling (pre-flight 4):** the fixture carries the production `(corpus_id, ingest_source)`
  key and the plan test asserts a `corpus_id=?` index search; the page-key row count covers search
  labels and returned-work markers only.
- **D7, ruling (pre-flight 4):** path validation and reuse selection run right after authorization
  and the `corpora/` initialization, before `readdir` and enqueue; the task receives the checked
  paths.
- **D8, ruling (pre-flight 4):** the POST is idempotent per `(userId, attemptId)`: a repeat with
  the same id never enqueues again and answers the current state (same id with another corpus or
  file: 409). Ambiguous failures (no status, timeout, 500/502/503/504) retry with the same id; an
  attempt stays unresolved and busy until a POST or GET returns a definite state, and `unknown`
  never resolves it. One map keyed by `(userId, attemptId)`; active entries are never evicted
  (terminal ones first); a cap full of active entries answers 429 before enqueue, pinned by the
  small-cap test. The reconnect check runs in the socket's `onopen` after its identity guard. The
  earlier 409-for-any-duplicate and "unknown means not enqueued" rules are removed.
- **D9, ruling (pre-flight 4):** crawl refresh and detail batches refuse redirects; `stop_event` is
  checked right before each refill; the 7-attempt bound counts from admission at the post-limiter
  check; crawl requests are billable, so a daily-budget 429 sets the event and raises before
  sleeping (tested); `_fetch_upstream_candidates` keeps its sort, `max_citations`,
  `raise_on_quota=True` and normalized-id dedup; a non-quota batch failure leaves that batch
  incomplete while the crawl continues; the 200-seed example distinguishes downstream from
  upstream, and the refresh-to-detail wait is documented.
- **D8, ruling (pre-flight 5):** terminal entries are kept for `REPLAY_WINDOW = 1 h`; eviction
  removes only expired terminal entries; a cap full of active or unexpired entries answers 429
  before enqueue. The client retries an ambiguous submission (no status, 408, 500, 502, 503, 504)
  with the same id for at most 10 minutes; every POST/GET reply carries a per-process `boot_id`,
  and a changed boot id or the 10-minute limit ends retries with "Outcome unknown — check the seed
  list" and **Extract** re-enabled. Authorization runs on every request; a replay is answered from
  the map before any new-run filesystem check. A later 4xx after an ambiguous submission is
  reconciled through the caller-scoped GET, else outcome unknown. Scheduled retries recheck the
  session and the current attempt before sending; a `done` event or sign-out cancels them. The
  unreachable frontend test is dropped; the unknown guard is tested directly; a cap-pressure test
  replays a completed attempt whose first reply was lost (no second enqueue).
- **D9, ruling (pre-flight 5):** `_fetch_upstream_candidates` keeps its return shape by default
  and the crawl opts in to rows (`with_rows=True`), with the legacy seed-expansion path pinned by
  the existing harness. Oversized candidate sets keep today's light rank-then-detail (light rank
  request, full detail only for kept ids); one-pass full detail only when candidates ≤
  `max_related`; both batched up to 100 ids.
- **D8, rulings (pre-flight 6):** automatic retries send the expected boot id; the server answers a
  mismatch with `412 boot_changed` after authorization and before any filesystem work or enqueue,
  and the client shows outcome unknown; a fresh click takes its boot id from its first valid
  acknowledgement. Outcome unknown stays in the session map until a matching `done`, a new attempt
  or sign-out; restore does not delete it; persisted state leaves its message out. Test payloads
  and the cap test's states (two corpora) corrected.
- **D9, ruling (pre-flight 6):** crawl rank batches use the 8-slot pool and the billable,
  redirect-refusing, stop-aware path; ordinary failures fall back to unranked; a rank-phase quota
  stops the level before its detail phase; the legacy helper is unchanged.
