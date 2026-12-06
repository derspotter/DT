# Review fixes, phase 10: performance plus the parked extraction and upload rows — design

Date: 2026-12-06. Branch `review-fixes-10` (worktree from master `5260a9e`).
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
  results byte-for-byte equal to `corpus_list.py`, whoever wrote the rows (Node or Python).
- Per-request and per-poll work does not rebuild label maps or re-prepare statements.
- The Kantropos browse never blocks the event loop on file stats, and paging does not restat.
- Non-ASCII upload names are stored as the user named them.
- Two corpora extracting the same upload do not share pages or count each other's rows.
- After A→B→A, a row whose extraction is still running shows it, and a late reply never touches
  another attempt or another corpus's saved rows.
- Keyword expansion and enrichment keep the configured concurrency and spend no more OpenAlex
  credits than today, but stop waiting on barriers and duplicate fetches.
- Crossref/OpenAlex answer first; Semantic Scholar only when they find no match.
- Each change has a test that fails on `5260a9e` and pins a mechanism (call counts, request
  counts, statement counts, stored names), never a duration.

## Decisions

### Backend reads

**D1. Precomputed sort and search keys in a side table, kept fresh by triggers (BE-03),
controller call.**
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
  The first boot after the deploy inserts one stale row per existing work
  (`INSERT INTO work_sort_keys (work_id) SELECT id FROM works WHERE id NOT IN (SELECT work_id FROM work_sort_keys)`).
- **Filling the keys.** `refreshWorkSortKeys(db)` computes stale rows with the existing JS
  functions (the same `searchableText`, `authorsSortKey` and `strOrEmpty(...).toLowerCase()`), at
  most 5,000 rows per call, in one write transaction under a 250 ms busy timeout (the
  `pipelineJobRetention.js:21-35` pattern: save, lower, restore). `listCorpus` calls it before
  opening its read transaction, only when the request has a `q` or a `title`/`authors`/`source`
  sort. `SQLITE_BUSY` is caught and skipped. Rationale for the cap: the first fill of 72k rows
  takes about 550 ms; 5,000 rows about 40 ms.
- **Reading the keys.** When `work_sort_keys` exists, the queries `LEFT JOIN work_sort_keys k ON
  k.work_id = w.id` and use `COALESCE(k.search_text, dt_corpus_search_text(w.title, w.authors, w.source))`,
  `COALESCE(k.title_key, dt_corpus_lower(w.title))`, `COALESCE(k.authors_key, dt_corpus_authors_key(w.authors))`
  and `COALESCE(k.source_key, dt_corpus_lower(w.source))`. SQLite evaluates `COALESCE` lazily, so
  the JS function runs only for rows still stale (beyond the cap, or after a skipped refresh).
  Results never depend on the refresh; only the speed does. Without the table (the golden fixture,
  a DB Node has not booted on) the SQL is today's.
- User-visible: same rows, same order. Measured on 72k rows: `q` count 49 ms + page 44 ms
  (was 290–450 ms), `title` sort 35 ms (was 100 ms).
- Rejected: FTS5 (tokenizes; breaks substring and cross-field parity), columns on `works` (widens
  a Python-owned table read with `SELECT w.*`), computing keys in Python on write (every writer,
  including raw `sqlite3` scripts, would need the rule), an in-memory key cache (rebuilt on every
  worker commit).
- Tests:
  - `corpus-list.test.js`: every golden case runs twice, on the fixture as today and after
    `ensureWorkSortKeys(db)`, with equal output.
  - New `corpus-sort-keys.test.js` (1,000 works in a temp DB with the table): the test wraps
    `dt_corpus_search_text`, `dt_corpus_lower` and `dt_corpus_authors_key` with counting functions
    (`db.function` re-registration after the first `listCorpus`). A second `q` listing and a second
    `title:asc` listing call them 0 times (on `5260a9e`: 1,000+ each). A raw
    `UPDATE works SET title = 'Zürich …'` through a Python `sqlite3` connection (the golden tests'
    interpreter; the test skips when it is missing, like them) succeeds (the triggers need no custom
    function), and the next `q=zürich` listing finds the row with exactly one function call per
    key column. With 6,000 stale rows, one listing computes 5,000 and still returns the right rows
    (the rest through `COALESCE`). An `INSERT OR IGNORE` and an `UPDATE OR IGNORE` on `works` leave
    the key stale, not old. With a second connection holding a write lock, the listing answers
    correct rows and the refresh is skipped (no throw).

**D2. ASCII fast path for the status sorts (BE-03).**
- `metadata` and `download` sort on short status words, which change on every worker step, so
  they get no stored key. `sortExpression` returns, for column `x`:
  `CASE WHEN typeof(x) = 'text' AND length(CAST(x AS BLOB)) = length(x) THEN lower(x) ELSE dt_corpus_lower(x) END`.
  For ASCII text SQLite's `lower()` equals Python's; NULL, numbers and non-ASCII text still take
  the JS function, so the empty-string and non-ASCII cases stay exact.
- Measured: 49 ms (was 196 ms). Test: golden `metadata`/`download` cases unchanged; in
  `corpus-sort-keys.test.js` a `metadata:asc` listing of 1,000 ASCII statuses calls
  `dt_corpus_lower` 0 times (on `5260a9e`: 1,000).

**D3. Memoise the three label maps (BE-47).**
- `loadPdfSourceLabels`, `loadSearchSourceLabels` and `loadSeedProvenance` go through the existing
  `memoised(db, key, compute)` (`pipelineReads.js:48-67`) with keys `pdf-labels\0<corpus>`,
  `search-labels` and `seed-provenance\0<corpus>`. `memoised` is stamped with `data_version` and
  `total_changes()`, so any commit (Node or a worker) rebuilds them; `listCorpus` already calls
  `noteCommittedState`, so values read inside its read transaction are stored. The maps are only
  read, never mutated, after they are built.
- User-visible: none. Accepted: while workers commit, the memo misses as today; it saves the
  rebuild on idle polls and paging.
- Test, `corpus-list.test.js`: with `db.prepare` wrapped, two identical listings with no write
  between prepare `FROM search_runs` once (on `5260a9e`: twice); after an `INSERT INTO search_runs`
  the next listing shows the new label.

**D4. Cached statements on the hot paths (BE-35), controller call on scope.**
- New `cachedStatement(db, sql)` in `dbHelpers.js`: a `WeakMap<db, Map<sql, Statement>>`.
  better-sqlite3 recompiles a cached statement after a schema change itself, and statements here
  are used with `.get`/`.all`/`.run` only (no open iterators), so reuse is safe.
- Used by: `getUserById`, `getCorpusRoleForUser`, `resolveCorpusRole`, `ensureLastCorpus` (its
  select and update), the `memoised` stamp query, and the inline statements in the live-refresh
  routes and the helpers they call (Problem 3's list). The implementer lists the converted sites in
  the commit message. The other click-path sites stay inline.
- User-visible: none (about 50 µs less per authenticated request).
- Test, new `hot-statements.test.js`: with `jest.spyOn(Database.prototype, 'prepare')`, two
  `GET /api/auth/me` requests prepare the `getUserById` SQL at most once in total (on `5260a9e`:
  once per request); two `GET /api/pipeline/worker/status` polls prepare no statement on the
  second poll.

**D5. Async, cached file probes for the Kantropos browse (BE-11 residual), controller call.**
- The count keeps today's meaning (missing PDFs excluded). After the read transaction,
  `listPendingKantroposWorkItems` becomes `async` and probes the distinct pending paths with
  `fs.promises.stat`, at most 16 at a time, instead of `fs.statSync` on the event loop.
- A module-level `Map<path, { present, at }>` keeps each answer for 60 s; a hit skips the probe;
  entries older than 60 s are pruned on each call. A PDF that appears or disappears shows within
  a minute.
- `buildKantroposBrowsePayload` already is `async`; its caller awaits it.
- User-visible: the same counts and flags; the server stays responsive while a large target loads,
  and "Load more" within a minute does not restat.
- Tests, `kantropos-browse.test.js`: with spies on `fs.statSync` and `fs.promises.stat`, a browse of
  a target with 30 pending works (5 with missing files) and `pendingLimit=10` answers today's
  `pending_items_count` (25) and `pending_skipped_missing_file` (5), calls `fs.statSync` 0 times
  for those paths (on `5260a9e`: 30) and `fs.promises.stat` 30 times; a second browse within 60 s
  calls it 0 times; with the clock advanced past 60 s (`jest.useFakeTimers` or an injected
  `now`), 30 again.

### Uploads and extraction

**D6. Upload names decoded as UTF-8 (FE-72).**
- In the `diskStorage.filename` callback (`app.js:4400`), before `path.basename`:
  `const name = recoverUtf8Name(file.originalname)`. `recoverUtf8Name(value)` returns
  `Buffer.from(value, 'latin1').toString('utf8')` when every char of `value` is ≤ U+00FF and the
  re-decoded text contains no U+FFFD; else `value` unchanged. So a raw UTF-8 name is repaired; a
  name busboy already decoded from RFC 5987 `filename*=UTF-8''…` (chars above U+00FF, or valid
  latin1 text that is not valid UTF-8) is kept. `clampUtf8Name` then works on the real UTF-8 bytes.
- Rejected: patching multer to pass `defParamCharset: 'utf8'` (a fork of a dependency for one line).
- The frontend needs no change: rows show `item.name` from the `File` object and use the returned
  `filename` as the key. Python receives the stored name as a UTF-8 argument already.
- **Names already stored stay as they are** (controller call): renaming them would break the
  `staged_uploads` rows, `ingest_source` keys, seed markers, `works.origin_key`/`source_pdf` and
  saved upload rows that point at them. Their only visible effect is a garbled label stem where no
  title was extracted; a re-upload gets the right name.
- Tests, `staged-uploads.test.js`: an upload attached as `Müller Ü.pdf` answers a `filename` ending
  in `-Müller Ü.pdf`, that file exists in the uploads directory, and `staged_uploads` holds the same
  name (on `5260a9e`: `MÃ¼ller Ã….pdf`). A hand-built multipart body with
  `filename*=UTF-8''%E2%82%AC.pdf` stores `-€.pdf`. A raw latin1 byte name (`0xFC`) is stored as
  busboy decoded it (`ü`), not replaced. Import and extraction of the UTF-8 name pass the
  ownership check.

**D7. Per-corpus page directory and per-corpus success counter (BE-60).**
- The pages of a run live in `BIB_OUTPUT_DIR/corpora/<corpusTag>/<baseName>` (`corpusTag` as today:
  the id or `none`). `get_bib_pages.py` gets `--output-dir BIB_OUTPUT_DIR/corpora/<corpusTag>`; the
  scraper's `--input-dir` and the `source_metadata.json` reads use the same directory. Staged names
  start with a UUID, so they never collide with `corpora`.
- Reuse when the upload is gone (`!inputExists && pagesExist`, `:4510-4514`, `:4678-4720`): the
  corpus's own directory first, else the legacy shared `BIB_OUTPUT_DIR/<baseName>` (read only, for
  extractions made before the deploy). Legacy directories are not moved or deleted.
- `countIngestEntries` counts `WHERE ingest_source = ? AND corpus_id IS ?` with the run's corpus id
  (`APIscraper_v2.py:875` writes it).
- One corpus still runs one extraction at a time (its queue); two corpora run in parallel, each
  with its own pages and its own Gemini upload, as today.
- User-visible: a run in one corpus no longer reports another corpus's references as its own, and
  no longer reads half-written pages from a parallel run.
- Tests, `extraction-models-route.test.js` harness (fake interpreter) or a new
  `extraction-corpora.test.js`: two extractions of one staged upload into corpora 1 and 2 give
  `get_bib_pages.py` two different `--output-dir` values, and each scraper `--input-dir` is its own
  corpus's directory (on `5260a9e`: equal). A fake page-mode scraper for corpus 2 that inserts one
  `ingest_entries` row with `corpus_id = 1` makes corpus 2 escalate through both inline steps and end
  `done status=failed reason=zero_after_escalation` (on `5260a9e`: `status=success` after the page
  step). With the upload deleted and only a legacy `BIB_OUTPUT_DIR/<baseName>` present, the reuse
  path reads it.

**D8. Extraction attempts remembered per user, corpus and file (FE-73), controller call.**
- A module-level `extractionAttempts = new Map()` in `App.svelte`, key
  `${authUser.id}:${corpusId}:${backendFilename}`, value `{ attempt, status, message }`. A counter
  gives each click a new `attempt` number. Sign-out (`sessionEpoch` bump, `:1992`, `:2011`) clears
  the map.
- `extractForItem` records `{ attempt, status: 'extracting', message: 'Submitting extraction request...' }`
  before the request. When the reply settles it updates the entry **only if** `entry.attempt` is
  still its own attempt (an older reply never overwrites a newer attempt). If the user is still
  in that session and corpus it also updates the row as today; otherwise it touches no row and
  writes no `localStorage` (so another corpus's saved row is never pruned or rewritten).
- `handleExtractionFrame`: an event updates the entry for `(user, event.corpus_id, filename)` if
  one exists, and updates the visible row only when the event's corpus is the current one (or
  either is unknown, as today's `corpusMatches`). Events reach every member of the event's corpus
  (`logSocket.js:52-57`), so a `done` for A that arrives while B is shown lands in the entry.
- `restoreStoredUploads` overlays the entries of the restored corpus onto the restored rows by
  `backendFilename`: a non-terminal entry (`extracting`, `queued`) sets that status and message (so
  **Extract** stays disabled, `:5041`); a terminal one (`extracted`, `failed`) sets its status and
  message and is then deleted from the map. Rows not in the map are unchanged.
- Rejected: writing late replies into the saved row (the reverted F3), and a server endpoint for
  running extractions (new surface for a frontend-only gap). Accepted: after a page reload, or if
  the log stream was down when the `done` event fired, a row can still look idle or stay
  `extracting` until the next ingest-runs poll prunes it (same as today on the current corpus).
- Tests, `seed-upload.spec.ts` (routed API, two corpora):
  - Extract in A with the extraction POST held; switch to B; release the reply (`202 started`);
    switch back to A: the row shows `extracting` and its **Extract** button is disabled; the
    extraction endpoint was called exactly once (on `5260a9e`: the row shows idle and a second click
    sends a second request).
  - Same, then a `done status=failed` event for A while B is shown: back in A the row shows
    `Extraction failed` and **Extract** is enabled again.
  - B's `localStorage` key holds exactly what it held before A's late reply (byte-equal).
  - Attempt 1 fails, attempt 2 is started; attempt 1's held second response (simulated through
    the same route handler releasing late) does not change the row from attempt 2's state.
  - A `done` event for corpus A with a file name that B's list also holds leaves B's row unchanged.

### Python throughput

**D9. Keyword expansion: one batched fetch per level, no second fetch, one pool (PY-07), owner
decision.**
- `_crawl_direction` works level by level (BFS levels, as today's queue order). For each level:
  - **Downstream.** Parents without `referenced_works` are refreshed together: one filter request
    per 100 ids (`filter=openalex_id:A|B|…`, `select` with `referenced_works`), replacing the
    per-work `fetch_work_by_openalex_id`. Then the union of all parents' candidate ids (deduped,
    minus ids already fetched in this crawl with the needed fields) is fetched once through
    `fetch_referenced_work_details(..., batch_size=100)` with a `select` that also carries
    `publication_date` (and `referenced_works,cited_by_api_url` when `level + 1 < max_depth`).
    Each parent then ranks its own candidates from those rows (same rule as `_rank_candidate_ids`:
    `cited_by_count` or `publication_date`, unranked ids last, then cap at `max_related`). The
    separate ranking requests go away.
  - **Upstream.** Each parent's citing list stays one `cites:` request (it is sorted and capped per
    parent, so it cannot be merged). The citing `select` adds `referenced_works_count,cited_by_count`
    (and the links when `level + 1 < max_depth`, through the existing `include_links`), and those
    rows are the details: no detail fetch follows.
  - Parents are then processed in queue order to append items and count `matched`/`added`, so
    `all_items` keeps today's order.
- **Concurrency.** One `ThreadPoolExecutor(max_workers=8)` per crawl runs the level's upstream
  requests, refilled as each finishes; `fetch_referenced_work_details` keeps its own pool of
  `min(batches, 8)`. 8 is today's configured cap; the global OpenAlex rate limiter still gates
  every request. A barrier remains only between levels (level n+1 needs level n).
- **Credits.** Every request is still a pure filter request (1 credit). Per level, the downstream
  fetch is at most `ceil(unique candidates / 100)` requests, against today's
  `ceil(candidates / 50)` ranking requests plus `ceil(kept / 50)` detail requests per parent; the
  upstream side drops all detail requests. So no run spends more credits than today.
  `batch_size` is a new parameter of `fetch_referenced_work_details` (default 50, so the CLI,
  `seed_expand.py:158` and `fetch_openalex_batch` are unchanged); OpenAlex accepts up to 100
  values in one OR filter.
- **Quota.** A quota error in any request stops new submissions; the level keeps what it fetched
  (partials and bare-id records as `_details_after_quota` does today), appends it in parent
  order, and the crawl stops after that level with `quota_exhausted`.
- `_collect_candidate_ids`, `_rank_candidate_ids` and `seed_expand.py` stay as they are (seed
  expansion handles one seed per call).
- User-visible: the same expanded works and counts; a 200-seed depth-1 expansion makes a handful of
  parallel requests instead of 400+ sequential ones.
- Tests, new `dl_lit_project/tests/test_keyword_expansion_batching.py` (session or
  `openalex_request_json` replaced by a recorder that answers from a dict of fake works):
  - Downstream, depth 1, three parents with 60 referenced ids each (150 unique), `max_related=30`:
    2 requests in total (on `5260a9e`: 9), no work id in more than one request, and each parent
    keeps the same 30 ids, in the same order, as the old ranking would.
  - Two parents without `referenced_works`: one refresh request (on `5260a9e`: two).
  - Upstream, depth 1, two parents: two `cites:` requests and no `openalex_id:` request (on
    `5260a9e`: two of each).
  - With `max_workers` observed through a counting executor, at most 8 requests run at once.
  - Existing `test_openalex_partial.py` quota tests keep passing; the one that asserts a detail
    fetch after a quota-stopped citing fetch (`test_keyword_citing_quota_keeps_the_partial_candidates`)
    changes to assert the partial citing rows are kept and no detail fetch runs.

**D10. Enrichment: one refilled pool, raw-download fallback inside the worker (PY-08), owner
decision.**
- One `ThreadPoolExecutor(max_workers=in_flight)` per `do_enrich`, with
  `in_flight = max(1, min(len(to_process), workers, 32, RAG_FEEDER_ENRICH_WAVE_SIZE))`: the same cap
  as today's wave, so concurrency does not change. The loop submits `in_flight` items, then submits
  the next one each time one completes (`concurrent.futures.wait(..., return_when=FIRST_COMPLETED)`).
- The pool task becomes `_tracked_enrich_or_download(entry, ...)`: it runs `_enrich_single` and, on
  no match or an exception, `_attempt_raw_download(entry)` in the same worker thread (that path
  already writes under `self.db_lock`, `worker.py:1234`, like the download pool). The main thread
  only writes results (`apply_enriched_metadata`, `mark_metadata_failed`, enqueue), with today's
  branches and texts.
- Yield checks (`_has_pending_corpus_download_jobs`, `_has_pending_interactive_jobs`) run before
  each new submission, at most once per completion, as often as today (once per two items). On a
  yield, nothing more is submitted, in-flight items finish and record, and the unstarted rows are
  released as today. A latch stops submissions; running items keep their claims, as today.
- The name `RAG_FEEDER_ENRICH_WAVE_SIZE` stays (it now means "items in flight"); its default stays
  2 (controller call; raising it is an owner choice once D11 has lifted the Semantic Scholar
  ceiling).
- User-visible: one slow item or fallback download no longer holds back the next items; the result
  counts and the result payload are unchanged.
- Tests, `test_worker_enrich_no_expansion.py` or a new `test_worker_enrich_pool.py` (fake
  enrichment with events, no network): with `in_flight = 2` and items A (blocks until released), B,
  C, D (instant): B, C and D all finish while A still blocks (on `5260a9e`: C waits for A).
  An item whose enrichment fails runs `_attempt_raw_download` on a pool thread
  (`threading.current_thread() is not threading.main_thread()`; on `5260a9e`: the main thread), and
  while it blocks the next item is enriched. At most `in_flight` items run at once. The yield and
  latch tests in `test_cli_download_leases.py` and `test_hung_items.py` keep passing.

**D11. Crossref/OpenAlex first, Semantic Scholar as the fallback (PY-28), owner decision.**
- In `process_single_reference` the Semantic Scholar block (`:1228-1257`) moves after the
  `if unique_results:` selection (`:1306-1330`): DOI lookup (step 0) → Crossref (step 8) and, when
  enabled, OpenAlex steps 1–7 and 9 plus the Crossref DOI resolution → `_select_best_result` →
  only if that gives no match, `search_semantic_scholar_match` and its own selection, unchanged.
  Steps, gates, thresholds and the payload are unchanged. `diagnostics["attempted_steps"]` lists
  `s2_match` last, and only when it ran. The status rule is unchanged: `api_error` only when nothing
  matched and some step had an API error.
- User-visible: references that Crossref or OpenAlex match no longer wait on Semantic Scholar's
  1 request/s limit, so raising the worker count speeds up enrichment. When both would match, the
  Crossref/OpenAlex record is now stored (`metadata_source` shows it); Semantic Scholar matches only
  what the others miss.
- Tests, `test_hygiene.py` next to the existing fake searcher (`:362`), a fake searcher recording the
  order of calls: a reference with a Crossref match calls step 8 and never `s2_match` (on
  `5260a9e`: `s2_match` first); with no Crossref match and an S2 match, the order is step 8 then
  `s2_match` and the S2 result is returned; with a DOI hit neither runs; a Crossref API error
  followed by an S2 match returns `matched`; both empty with a Crossref API error returns
  `api_error`.

## Non-goals

- **Phase 11 (structure):** BE-23 (schema module and `user_version`), FE-10, PY-30, PY-23.
- Parked rows not in this phase: BE-56, BE-57, BE-58, BE-61, BE-62, FE-69, FE-70, FE-71, PY-58
  remainder, and the earlier parked BE-39, BE-52, PY-33, FE-17 remainder.
- No FTS index and no new search syntax (D1 keeps substring semantics).
- No statement hoisting outside the hot paths (D4); the click-path sites stay inline.
- No rename or repair of upload names stored before the deploy (D6); no move of legacy page
  directories (D7).
- No server endpoint for running extractions (D8); a page reload still forgets in-flight
  extractions.
- No change to the enrichment concurrency default, the OpenAlex rate limiter or the Semantic
  Scholar limiter (D10, D11).
- `seed_expand.py`, `_collect_candidate_ids` and the CLI's citation fetch keep their request
  pattern (D9).

## Order of work

Six tasks. Tasks 1, 2 and 3 edit `backend/src/app.js`: in that order. Task 4 (frontend) can run
beside Tasks 1–3. Tasks 5 and 6 both edit `dl_lit/OpenAlexScraper.py` (different functions): 5
then 6; both can run beside Tasks 1–4.

1. **Corpus list keys and labels:** D1, D2, D3 (`corpusList.js`, `app.js` schema call next to
   `:1033`; `corpus-list.test.js`, new `corpus-sort-keys.test.js`).
2. **Hot statements and the Kantropos browse:** D4, D5 (`dbHelpers.js`, `pipelineReads.js`,
   `app.js` auth helpers, live-refresh routes and `listPendingKantroposWorkItems`; new
   `hot-statements.test.js`, `kantropos-browse.test.js`, `db-helpers.test.js`).
3. **Upload names and per-corpus extraction:** D6, D7 (`app.js` upload storage and extraction route;
   `staged-uploads.test.js`, `extraction-models-route.test.js` or new
   `extraction-corpora.test.js`).
4. **Extraction attempts across corpus switches:** D8 (`App.svelte`; `seed-upload.spec.ts`).
5. **Keyword expansion:** D9 (`backend/scripts/keyword_search.py`, `dl_lit/OpenAlexScraper.py`
   `fetch_referenced_work_details`/`fetch_citing_work_ids`; new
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
  - `git grep -n "fetch_work_by_openalex_id" -- backend/scripts/keyword_search.py` finds its
    definition and the seed resolution only, not `_crawl_direction`.
- Temp DBs only; never `dl_lit_project/data/literature.db` or any other dev or prod DB.

## Review focus

- D1: triggers use only built-in SQL and delete-then-insert (no `OR` clause); `COALESCE` keeps
  results exact when keys are stale or the table is missing; the refresh never runs inside the read
  transaction, never blocks longer than 250 ms, and its busy timeout is always restored.
- D3/D4: a memoised map or cached statement is never mutated or held across connections.
- D5: the count semantics are unchanged; the cache is bounded and expires.
- D6: names above U+00FF and invalid UTF-8 are kept, not mangled twice; `clampUtf8Name` still cuts
  on code points.
- D7: the reuse path checks `ensureInsideDirectory` for both directories; the counter's `IS ?`
  matches a NULL corpus.
- D8: no path writes another corpus's `localStorage` key; an older attempt never wins; sign-out
  clears the map.
- D9: request counts and credits never exceed today's for any input; ranking ties match
  `_rank_candidate_ids`; quota partials are kept.
- D10: DB writes stay on the main thread except the existing locked raw-download write; yields and
  latches release exactly the unstarted rows.
- D11: S2 still runs for every reference the others cannot match; diagnostics and the retry rule
  are unchanged.

## Controller calls (the owner may override any)

- **D1 (BE-03), call:** a `work_sort_keys` side table filled by Node and invalidated by plain SQL
  triggers (works for Python writers without Python changes); at most 5,000 rows refreshed per
  request under a 250 ms busy timeout; `COALESCE` fallback to the JS functions. FTS rejected
  (breaks parity).
- **D2 (BE-03), call:** status sorts take SQLite `lower()` for ASCII text, the JS function otherwise.
- **D4 (BE-35), call:** only per-request auth, the memo stamp and the live-refresh routes are
  hoisted; the rest stays inline.
- **D5 (BE-11), call:** keep the missing-file count exact; async probes, 16 at a time, cached 60 s.
- **D6 (FE-72), call:** repair in the filename callback, no multer fork; names stored before the
  deploy are not renamed.
- **D7 (BE-60), call:** per-corpus page directory with a read-only fallback to the legacy shared
  one; counter scoped by corpus. (Alternative: serialize one file's extractions across corpora.)
- **D8 (FE-73), call:** in-memory per-attempt map keyed by user, corpus and file, overlaid on
  restore; no server endpoint; reload still forgets.
- **D9 (PY-07), owner decision + call:** level-wide batches of 100 ids, citing rows used as
  details, one pool of 8 per crawl; a barrier remains between BFS levels.
- **D10 (PY-08), owner decision + call:** in-flight cap equals today's wave cap (default 2). Owner
  question: raise `RAG_FEEDER_ENRICH_WAVE_SIZE`'s default (for example to the worker count, 6) once
  D11 is live?
- **D11 (PY-28), owner decision:** Crossref/OpenAlex first, Semantic Scholar only on no match;
  stored `metadata_source` shifts towards Crossref/OpenAlex for new enrichments.
