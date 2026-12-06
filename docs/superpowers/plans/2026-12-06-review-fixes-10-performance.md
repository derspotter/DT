# Review fixes, phase 10: performance plus the parked extraction and upload rows — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove the per-row and per-request costs named in BE-03, BE-47, BE-35 and BE-11; store
UTF-8 upload names (FE-72); give each corpus its own extraction pages and counts (BE-60); keep
extraction attempts correct across corpus switches and lost replies (FE-73); batch keyword
expansion (PY-07); refill the enrichment pool (PY-08); try Crossref/OpenAlex before Semantic
Scholar (PY-28).

**Architecture:** Six tasks in the spec's order.
1. Corpus list keys and labels (`corpusList.js`, `corpus_list.py`, `app.js` schema, `index.js`).
2. Hot statements and the Kantropos browse (`dbHelpers.js`, `pipelineReads.js`, `app.js`).
3. Upload names and per-corpus extraction (`app.js`, `APIscraper_v2.py`).
4. Extraction attempts (`app.js`, `logSocket.js`, `lib/api.js`, `App.svelte`).
5. Keyword expansion (`keyword_search.py`, `OpenAlexScraper.py`, `utils.py`).
6. Enrichment pool and source order (`worker.py`, `OpenAlexScraper.py`).

New schema: the `work_sort_keys` table, its partial index and three triggers on `works` (D1). No
new dependency. No new Playwright spec (Task 4 extends `seed-upload.spec.ts`, already in the CI
list), so `.github/workflows/ci.yml` is not edited. New Jest files and pytest files are picked up
by CI's `npm test` and `python -m pytest tests -q` without changes.

**Tech Stack:** Node 20, Express 5, better-sqlite3 (SQLite 3.51), Jest + supertest; Svelte 5
(legacy syntax) + Vite 7, Playwright (mocked); Python 3.11
(`/home/jay/DT/dl_lit_project/.venv/bin/python`), pytest, sqlite3, requests.

**Spec:** `docs/superpowers/specs/2026-12-06-review-fixes-10-performance-design.md` (at `c61aff5`,
plus the plan pre-flight 1 spec edits in this commit: D3's tie-break note, D8's click-time boot id
and `412` handling).

Revised after the plan pre-flight
(`.superpowers/sdd/2026-12-06-review-fixes-10-performance/plan-preflight-1.md`); every finding is a
**controller ruling (plan pre-flight 1)**. There is no further pre-flight; per-task Codex gates
follow.
Each task names its decisions (D1–D11); read them, including every "controller ruling
(pre-flight N)" paragraph, with the task. Where this plan and the spec differ, the spec wins.

## Setup (controller, once, before Task 1)

- `cd backend && npm ci`
- `cd frontend && npm ci && npx playwright install chromium`
- The worktree has no venv; use `/home/jay/DT/dl_lit_project/.venv/bin/python`.

## Parallelism and shared files

| Task | Surface | Runs |
|---|---|---|
| 1 Corpus list (BE-03, BE-47) | backend (+ oracle script) | first |
| 2 Hot statements, browse (BE-35, BE-11) | backend | after 1 |
| 3 Upload names, per-corpus extraction (FE-72, BE-60) | backend + Python | after 2 |
| 4 Extraction attempts (FE-73) | backend + frontend | after 3 |
| 5 Keyword expansion (PY-07) | Python | parallel to 1–4 |
| 6 Enrichment pool, source order (PY-08, PY-28) | Python | after 5 |

- `backend/src/app.js`: Tasks 1, 2, 3, 4, in that order. `backend/src/index.js`: Task 1
  (refresh start) and Task 4 (event forwarder). Task 4 reorders the head of the extraction
  route that Task 3 builds (replay lookup before D7's filesystem steps).
- `dl_lit/OpenAlexScraper.py`: Task 5 (`fetch_referenced_work_details`, new
  `fetch_work_details_batch`, `fetch_citing_work_ids`) and Task 6 (`process_single_reference`).
- `dl_lit/APIscraper_v2.py`: Task 3 only. `dl_lit/utils.py`: Task 5 only.
- Python tasks share no file with Tasks 1–4 except Task 3's `APIscraper_v2.py`.

## Global Constraints

- Work only in `/home/jay/DT/.worktrees/review-fixes-10`, on branch `review-fixes-10`. Do not push.
- Never open `dl_lit_project/data/literature.db` or any other dev or prod `*.db`; tests use
  `tmp_path` / `fs.mkdtempSync` DBs. Set `RAG_FEEDER_OPENALEX_QUOTA_PATH` into `tmp_path` in any
  test that reaches `openalex_request_json`. No test makes a real network call.
- Never use bounded-repeat quantifiers (`{m,n}`) in `grep` patterns.
- Greps run from the worktree root as `git grep --untracked -n …`. Commits stage explicit file
  lists, never `git add -A`. Don't commit `CODE_REVIEW.md`, `Korpus builder.txt`,
  `jochen_enriched.md` or `.superpowers/`.
- Commands:
  - Jest: `cd backend && npm test -- tests/<file> --runInBand`;
  - Python: from `dl_lit_project`, `/home/jay/DT/dl_lit_project/.venv/bin/python -m pytest tests/<file> -q`;
  - Playwright: `cd frontend && E2E_FRONTEND_PORT=5190 npx playwright test tests/<spec> --workers=1`
    (check `ss -ltn` that 5190 is free; never 5175; never a `*.real*` spec).
- Tests pin mechanisms (call counts, request counts, statement counts, query plans, stored
  names), never wall-clock times. Race tests gate replies and assert after release; no
  `waitForTimeout`. Time-based behaviour uses an injected clock (`now`) or `page.clock`.
- Exact values from the spec:
  - D1: refresh batch 1,000 rows, `busy_timeout = 0` during a batch, idle/busy poll 5 s;
  - D5: 16 probes in flight, TTL 60 s, 100,000 cache entries;
  - D6: decoder `new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })`;
  - D7: pages under `BIB_OUTPUT_DIR/corpora/<corpusTag>/<baseName>`; reason `zero_yield` (reuse);
  - D8: id pattern `^[A-Za-z0-9_-]{8,64}$`; texts `Invalid attemptId`, `attemptId already used`
    (409), `Too many extractions in progress` (429), `Server restarted` with
    `code: 'boot_changed'` (412), row message `Outcome unknown — check the seed list`; cap 1,000;
    `REPLAY_WINDOW` 1 h; retry backoff 2 s, 5 s, 10 s, then 30 s, for at most 10 min; ambiguous =
    no status, 408, 500, 502, 503, 504;
  - D9: up to 100 ids per batch, `per-page` = batch length, pool of 8, at most 7 admitted attempts
    after a stop;
  - D10: in-flight cap `min(len, workers, 32, RAG_FEEDER_ENRICH_WAVE_SIZE)` (default 2).
- Each commit message names the rows it closes and ends with:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01U3c4gfg7jQvvmPdpLNBN5T
  ```

## Review Focus

1. **Corpus list results never change**, whether keys are fresh, stale or missing, and whoever
   wrote the row (Python included); the request path writes nothing (Task 1).
2. **Per-request authorization still reads the DB every time**; only statements are cached (Task 2).
3. **No artifact path is touched before the owner and corpus checks**, and no child starts after a
   failed path check (Task 3).
4. **No second paid extraction from a retry**: same-id POSTs replay, a restarted server answers
   412 before any work, and the row shows outcome unknown rather than guessing (Task 4).
5. **No more OpenAlex credits than today in PY-07/PY-08**, and a quota stop admits at most 7
   further attempts (Task 5).
6. **No DB access from a pool thread** in the enrich loop (Task 6).

---

### Task 1: Corpus list keys and labels (BE-03, BE-47)

Spec D1, D2, D3.

**Files:**
- Modify: `backend/src/corpusList.js` (`registerFunctions` `:135-143`, `sortExpression`
  `:174-186`, loaders `:204-257`, `readCorpus` `:342-497`).
- Modify: `backend/scripts/corpus_list.py` (`load_seed_provenance` `:124-135`: tie-break only).
- Modify: `backend/src/app.js` (`ensureAuthSchema`, next to the `works` indexes `:1033-1034`):
  call `ensureWorkSortKeys(db)`.
- Modify: `backend/src/index.js` (next to `startPipelineJobRetention`, `:104`).
- Test: `backend/tests/corpus-list.test.js`, `backend/tests/fixtures/corpus-list.sql`; create
  `backend/tests/corpus-sort-keys.test.js`.

**Interfaces:**
- Produces (`corpusList.js`):
  - `ensureWorkSortKeys(db): void`: table `work_sort_keys`, index `idx_work_sort_keys_stale`,
    triggers `trg_work_sort_keys_ai`, `trg_work_sort_keys_au`, `trg_work_sort_keys_ad` (DDL as in
    D1, delete-then-insert), and the one-pass stale-row insert for existing works;
  - `refreshWorkSortKeys(db, { limit = 1000 } = {}): { updated: number, busy: boolean, remaining: boolean }`;
  - `startWorkSortKeyRefresh(db, { pollMs = 5000 } = {}): { stop(): void }`: `setImmediate` after
    a committed batch with `remaining`, else (idle or `busy`) an `unref`'d 5 s timer.
- Consumes: nothing from other tasks.

- [ ] **Step 1: Write the tests.**
  - Fixture (`corpus-list.sql`): `ingest_source_metadata` gets
    `PRIMARY KEY (corpus_id, ingest_source)`; add one row whose `ingest_source` is padded with
    spaces and U+00A0, two rows of one corpus keyed `k` and ` k ` with different titles, and two
    markers for one work with equal `marked_at` and different labels. Golden cases stay as the
    oracle.
  - `corpus-list.test.js`: every golden case also runs (a) after `ensureWorkSortKeys` + a full
    refresh and (b) with the table present and every key stale; output equal to the script each
    time. The tied-marker case asserts the winner directly: the later-inserted marker's label
    (spec D3's user-visible exception). Plan test: `EXPLAIN QUERY PLAN` of the scoped PDF-label
    query shows a search using `corpus_id=?`. Page-label test (plan pre-flight 1): 1,000 extra
    `search_runs` and 1,000 off-page markers **in the requested corpus**, with several markers on
    some returned works; a 5-row page's search-label statement returns at most the page's search
    keys and the marker statement only rows of the returned works (wrapped `.all`); the PDF-label
    query is excluded from the count.
  - `corpus-sort-keys.test.js` (1,000 works, table present, refreshed): counting re-registrations
    of the three UDFs → `q` and `title:asc` listings call them 0 times; `metadata:asc` over ASCII
    statuses calls `dt_corpus_lower` 0 times; a listing runs no `INSERT`/`UPDATE`/`DELETE`
    (wrapped `prepare`/`run`); a Python `sqlite3` `UPDATE works SET title = 'Zürich …'` succeeds
    and `q=zürich` finds the row through the fallback in both the grouped count and the page
    statement (`total` 1 and the item returned; the UDF runs for that row in each), then 0 calls
    after one refresh (plan pre-flight 1; skip when the interpreter is missing, as the golden
    tests do); `INSERT OR IGNORE` and `UPDATE OR IGNORE` leave the key
    stale; 2,500 stale rows → 1,000 per refresh; with another connection in `BEGIN IMMEDIATE`,
    refresh returns `busy: true`, writes nothing, and `busy_timeout` reads its old value; query
    plans with `q` keep `idx_works_year_id` (large default sort) and `idx_corpus_works_added`
    (scoped `added`), neither with `USE TEMP B-TREE FOR ORDER BY`.
- [ ] **Step 2: RED.** `cd backend && npm test -- tests/corpus-sort-keys.test.js --runInBand` fails
  (`ensureWorkSortKeys` is not exported); `tests/corpus-list.test.js` fails on the new fixture rows
  (tie-break and padded-key cases) and on the page-label count.
- [ ] **Step 3: Implement.**
  - D1 reading: each key as a correlated scalar lookup with the UDF fallback, used only when
    `tableExists(db, 'work_sort_keys')`; the `q` term and sort keys in all three query shapes;
    no `FROM` clause changes.
  - D2: `metadata`/`download` keys use the ASCII guard `CASE` from the spec.
  - D3: page-scoped loaders (`json_each(?)`, numbers for ids); marker order
    `ORDER BY marked_at DESC, rowid DESC` in JS and in `corpus_list.py`; scoped PDF labels by
    `WHERE corpus_id = ? ORDER BY rowid`, unscoped by today's query plus `ORDER BY rowid`,
    normalized and filtered in JS with today's last-row-wins; the `seed` sort loads with the full
    filtered set's keys.
  - `listCorpus` never calls `refreshWorkSortKeys`. `index.js` starts `startWorkSortKeyRefresh`.
- [ ] **Step 4: GREEN.** Both files pass; then `cd backend && npm test -- tests/pipeline-reads.test.js tests/schema-indexes.test.js --runInBand`.
  `git grep --untracked -n "refreshWorkSortKeys" -- backend/src/corpusList.js` shows no call
  inside `listCorpus`/`readCorpus`.
- [ ] **Step 5: Commit**: `backend: precomputed corpus sort/search keys and page-scoped labels (BE-03, BE-47)`

---

### Task 2: Hot statements and the Kantropos browse (BE-35, BE-11 residual)

Spec D4, D5.

**Files:**
- Modify: `backend/src/pipelineReads.js` (`memoised` stamp `:50`, the count queries).
- Modify: `backend/src/app.js`: `getCorpusRoleForUser` `:1291`, `resolveCorpusRole` `:1308`,
  `ensureLastCorpus` `:1321`, `getUserById` `:1991`, the live-refresh routes (`:5691`, `:6040`,
  `:6050`, `:6063`, `:6368`, `:6408`) and their helpers. The full worker-status path (plan
  pre-flight 1), every statement of which goes through `cachedStatement`:
  `requireAuth` → `getUserById`, `ensureLastCorpus` (select, update), `resolveCorpusRole`
  (admin `SELECT 1 FROM corpora`, `getCorpusRoleForUser`); `dbDrivenWorkerStatus` (`:6339`) →
  `readPipelineDaemonStatus` (`:3091`: `tableExists('daemon_heartbeat')`, the heartbeat select);
  `readWorkerBacklogSummary` (`:3188`: `tableExists('works')`, `readWorkStateCounts` with the
  `memoised` stamp and its count queries in `pipelineReads.js`, `corpusIsSmall`). The schema and
  membership lookups still execute on every call; only their statements are reused.
- Modify: `backend/src/dbHelpers.js`: `tableExists` and `listTableColumns`' probe use
  `cachedStatement` (fixed SQL; `PRAGMA table_info(${table})` stays inline); `listPendingKantroposWorkItems`
  `:1792-1894`, `upstreamFileIsPresent` `:1896-1904`, `buildKantroposBrowsePayload` `:1906`.
- Test: `backend/tests/db-helpers.test.js`, `backend/tests/kantropos-browse.test.js`; create
  `backend/tests/hot-statements.test.js`.

**Interfaces:**
- Produces (`dbHelpers.js`): `cachedStatement(db, sql: string): Statement` (WeakMap per db, Map
  per SQL text; literal SQL only).
- Produces (`app.js`, module level): `probeUpstreamFile(filePath): Promise<boolean>` (shared
  in-flight map, global cap 16, cache TTL 60 s / 100,000 entries, `isFile()`), and a test hook
  `configureUpstreamFileProbe({ ttlMs, maxEntries, maxInFlight, now })` that also resets state.
- Consumes: nothing from Task 1.

- [ ] **Step 1: Write the tests.**
  - `db-helpers.test.js`: same SQL → same statement object; another db → another object.
  - `hot-statements.test.js` (`jest.spyOn(Database.prototype, 'prepare')`): two `GET /api/auth/me`
    prepare the `getUserById` SQL at most once in total; two admin
    `GET /api/pipeline/worker/status` polls succeed, with the backlog memo invalidated between
    them (`resetWorkStateMemo()` or a write), and the second prepares nothing while still
    recomputing the backlog (plan pre-flight 1); deleting the caller's `user_corpora` row between
    requests turns the next into today's no-access answer; jobs-summary with varying numbers of
    `job_ids` and `types`, then one shape repeated: the repeated shape's dynamic statement is
    prepared again (it is not cached).
  - `kantropos-browse.test.js`: 30 pending works (5 missing files, 1 path a directory),
    `pendingLimit=10`: today's `pending_items_count` and `pending_skipped_missing_file`;
    `fs.statSync` 0 calls on those paths; `fs.promises.stat` 30 calls; two concurrent browses → 30
    in total; a second browse within 60 s → 0; clock past 60 s → 30; a never-resolving stat stub →
    at most 16 outstanding; `maxEntries: 10` → never more than 10 cached.
- [ ] **Step 2: RED.** `cd backend && npm test -- tests/hot-statements.test.js tests/kantropos-browse.test.js tests/db-helpers.test.js --runInBand`:
  prepare counts are one per request; `statSync` is called 30 times; `cachedStatement` and the
  probe hook are missing.
- [ ] **Step 3: Implement.** Convert only fixed SQL literals on the named paths to
  `cachedStatement`; jobs-summary's dynamic `IN (…)` statement stays inline. Browse: async after
  the read transaction; the summary uses today's formulas.
- [ ] **Step 4: GREEN.** The three files pass, then
  `cd backend && npm test -- tests/auth.test.js tests/access-revalidation.test.js tests/pipeline-reads.test.js --runInBand`.
  List the converted sites in the commit body.
- [ ] **Step 5: Commit**: `backend: cached hot-path statements and async shared file probes (BE-35, BE-11)`

---

### Task 3: Upload names and per-corpus extraction (FE-72, BE-60)

Spec D6, D7.

**Files:**
- Modify: `backend/src/app.js`: next to `clampUtf8Name` (`:126`), the `diskStorage.filename`
  callback (`:4400`), the extraction route (`:4477-4900`): `corpora/` init, path checks, reuse
  selection, sidecar reads (`:4682`, `:4763`), `countIngestEntries` (`:4809`), the reuse branch
  (`:4702-4716`) and `runInlineFallback` (`:4650-4677`).
- Modify: `dl_lit_project/dl_lit/APIscraper_v2.py` (directory walk, `:1048-1049`).
- Test: `backend/tests/staged-uploads.test.js`; create `backend/tests/extraction-corpora.test.js`
  (reuse the fake interpreter of `extraction-models-route.test.js`); create
  `dl_lit_project/tests/test_apiscraper_dir_walk.py`.

**Interfaces:**
- Produces (`app.js`): `export function recoverUtf8Name(value: string): string`;
  `checkArtifactPath(root, target): boolean` (lstat each existing component; deepest existing
  ancestor's realpath strictly inside the root's realpath); `ensureCorporaDir(): boolean`
  (`mkdirSync` non-recursive, `EEXIST` ok, then lstat real directory).
- Produces (`APIscraper_v2.py`): `_list_input_pdfs(input_dir) -> list[str]` (os.walk
  `followlinks=False`, skip symlinked files, prune dot-directories, skip dot-files, `.pdf`
  case-sensitive, `sorted` full paths).
- Consumes: nothing from Tasks 1–2. Produces for Task 4: the route's checked paths
  (`pagesDir`, `reuseDir`, `outputDir`) computed before enqueue and passed into the task.

- [ ] **Step 1: Write the tests.**
  - `staged-uploads.test.js`: `Müller Ü.pdf` → `filename` ends `-Müller Ü.pdf`, file on disk,
    `staged_uploads` row equal; hand-built `filename*=UTF-8''%E2%82%AC.pdf` → `-€.pdf`; raw byte
    `0xFC` → `ü`; raw UTF-8 with U+FFFD kept; raw `EF BB BF` + `Ü.pdf` keeps U+FEFF;
    raw `a/..\Ü.pdf` → `-Ü.pdf`; import and extraction of the UTF-8 name pass the owner check.
  - `extraction-corpora.test.js`: corpora 1 and 2 extracting one upload get different
    `--output-dir` values under `corpora/` and their own `--input-dir`; a corpus-2 page scraper that
    inserts a row with `corpus_id = 1` ends `done status=failed reason=zero_after_escalation`; the
    same fake on the reuse branch and on the early inline branch ends `status=failed`; upload
    deleted: legacy `BIB_OUTPUT_DIR/<baseName>` reused, `corpora/1/<baseName>` not reused for
    corpus 2 (404); a symlinked corpus directory pointing outside → 404, no child; `corpora/` a
    symlink with the leaf missing → 404, no child; a symlinked `source_metadata.json` is not read;
    fresh root (no `corpora/`) → success, `corpora/` a real directory afterwards; an unowned name →
    404 with no `stat` under `BIB_OUTPUT_DIR`; a failed path check answers before the `202` and
    before `pdf_page_count.py` runs.
  - `test_apiscraper_dir_walk.py`: `a.pdf`, symlink `b.pdf`, symlinked dir with `c.pdf`,
    `.hidden.pdf`, `.cache/d.pdf`, `z/e.pdf` → `[a.pdf, z/e.pdf]`.
- [ ] **Step 2: RED.** `cd backend && npm test -- tests/staged-uploads.test.js tests/extraction-corpora.test.js --runInBand`
  (garbled names; shared `--output-dir`; `status=success`); the pytest file fails (no
  `_list_input_pdfs`).
- [ ] **Step 3: Implement.** D6: decode, then today's sanitization, then `clampUtf8Name`. D7 order:
  phase 9's checks → `ensureCorporaDir` → select and check paths → existence/`readdir` → enqueue
  with the checked paths. Sidecar read only when lstat is a regular file. Counter
  `WHERE ingest_source = ? AND corpus_id IS ?` on every success path. `get_bib_pages.py` is not
  changed (spec D7, rejected finding).
- [ ] **Step 4: GREEN.** Both Jest files and the pytest file pass; then
  `cd backend && npm test -- tests/extraction-models-route.test.js tests/import-seed-route.test.js --runInBand`
  and `/home/jay/DT/dl_lit_project/.venv/bin/python -m pytest tests/test_apiscraper_v2_args.py -q`.
- [ ] **Step 5: Commit**: `backend: UTF-8 upload names, per-corpus extraction pages and counts (FE-72, BE-60)`

---

### Task 4: Extraction attempts (FE-73)

Spec D8. Runs after Task 3.

**Files:**
- Modify: `backend/src/app.js`: `createApp` (boot id, attempt map), extraction route head and
  events (`:4477`, `:4532`, `:4552`), new `GET /api/extract-bibliography/attempts/:attemptId`,
  `/api/auth/me` (`:3765`).
- Modify: `backend/src/logSocket.js` (`deliver`, `broadcastEvent` `:59-66`, `:111-114`) and
  `backend/src/index.js` (the forwarder `broadcastEvent(payload)` at `:99-101` becomes
  `broadcastEvent(payload, target)` and passes `target` through; plan pre-flight 1).
- Modify: `frontend/src/lib/api.js` (`extractBibliography` `:293`; new `fetchExtractionAttempt`;
  `requestJson`'s error path `:101-104` keeps `code` and `boot_id` from the error body on the thrown
  error, so the client can see `412 boot_changed`; plan pre-flight 1).
- Modify: `frontend/src/App.svelte`: `persistStoredUploads` `:781`, `restoreStoredUploads`
  `:812`, `extractionEventFromObject` `:893` (keeps `attempt_id`, keeps a `null` corpus id as
  `null`), `updateExtractionProgressFromLog` `:1127-1330` (drop the `:1260` status write),
  sign-out (`:1992`, `:2011`), `extractForItem` `:2722`, `handleExtractionFrame` `:4509`,
  `ws.onopen` `:4583`, the dev-only hook block `:4787`.
- Test: create `backend/tests/extraction-attempts.test.js`; extend
  `backend/tests/log-socket.test.js`; extend and migrate `frontend/tests/seed-upload.spec.ts` and
  migrate `frontend/tests/logs-stream.spec.ts` (`:121`).

**Interfaces:**
- Produces (server): `createApp({ …, extractionAttempts: { cap = 1000, replayWindowMs = 3_600_000, now = Date.now } })`;
  POST body `{ corpusId, attemptId, expectedBootId? }`; replies `202 { attempt_id, state, boot_id }`,
  `400`, `409`, `412 { error: 'Server restarted', code: 'boot_changed', boot_id }`, `429`; GET reply
  `{ state, boot_id }` (`queued | running | success | failed | unknown`); `/api/auth/me` adds
  `boot_id`; events add `attempt_id` and are delivered to the initiator only
  (`broadcastEvent(payload, { userId })`, `user_id` never sent).
- Produces (client): `extractBibliography(filename, { corpusId, attemptId, expectedBootId })`,
  `fetchExtractionAttempt(attemptId)`; dev-only `window.__dtExtraction.applyStatus(key, reply)`.
- Consumes: Task 3's checked paths; the replay lookup sits before them.

- [ ] **Step 1: Write the tests.**
  - `extraction-attempts.test.js` (fake interpreter; cap and clock injected): `boot_id` on POST,
    GET and `/me`; `attempt_id` on POST and both events; invalid id and non-string → 400, no run;
    same id/corpus/file → `202` with `queued`, `running`, `failed`, one run; same id, other file
    → 409, no run; second user's same id → separate attempt; replay after deleting the upload and
    its pages → `202` with stored state (no 404), a new id → 404; replay after losing write access
    → 403; `expectedBootId` from another process → 412, zero runs, no `corpora/` created; cap 3:
    attempt 1 reply discarded, runs to `failed`, attempts 2 and 3 `running` in two corpora, a
    fourth id → 429 no run, replay of attempt 1 → `202 { state: 'failed' }` no second run, clock
    past `endedAt + 1 h` → a new id evicts attempt 1 and is accepted, running entries stay; GET:
    `queued` → `running` → `failed` for a zero-yield run, `unknown` for another user's id and an
    unknown id.
  - `log-socket.test.js`: two corpus members connected; an attempt-bearing frame reaches only the
    initiator, without `user_id`; a frame without `attempt_id` reaches both. End to end (plan
    pre-flight 1): with the real `index.js` wiring (or `createApp` given the same forwarder over a
    live `logSocket`), a real extraction POST by member 1 delivers its `started` frame to member
    1's socket only.
  - Existing fixtures (plan pre-flight 1): `seed-upload.spec.ts` (`:438`) splits the one
    extraction matcher into the POST and the status GET, echoes `attempt_id` and `boot_id` with a
    `state`, and its exact-body assertion becomes `{ corpusId, attemptId }` (plus
    `expectedBootId` on retries); its cross-corpus and progress checks keep their assertions.
    `logs-stream.spec.ts` (`:121`) tags its extraction frames with the attempt id of the click it
    drives, and keeps its progress assertions.
  - `seed-upload.spec.ts` (routed, two corpora, `page.clock`): every frontend case listed in spec
    D8 Tests, including: POST held across A→B→A and a reconnect → busy, no GET sent, one GET after
    the `202`; the unknown guard through `__dtExtraction.applyStatus`; aborted / 408 / 502 retried
    with the same id; a scheduled retry cancelled by `done` and by sign-out; `412 boot_changed` →
    outcome unknown, no more POSTs, **0 status GETs**, Extract enabled; 10 min of aborts → same; a
    403 retry → **exactly 1 GET**, `running` (same boot id) busy, `unknown` → outcome unknown; a
    lost first reply followed by a corpus switch whose `/me` carries a new `boot_id`: the retry
    still sends the click-time `expectedBootId` and gets 412 (no second run), then outcome unknown
    (plan pre-flight 1); late `done` after A→B→A over outcome unknown →
    `Extraction failed`, saved row never holds the message; terminal beats late replies; B's
    `localStorage` key byte-equal; attempt-1 replies ignored under attempt 2; foreign `started`
    ignored; text log lines change no status.
- [ ] **Step 2: RED.** `cd backend && npm test -- tests/extraction-attempts.test.js tests/log-socket.test.js --runInBand`
  (no `attempt_id`, no endpoint, frames reach both members);
  `cd frontend && E2E_FRONTEND_PORT=5190 npx playwright test tests/seed-upload.spec.ts --workers=1`
  (idle row after A→B→A, second POST sent).
- [ ] **Step 3: Implement.**
  - Server route order: auth middlewares → `attemptId` check → `expectedBootId` check → filename
    validation and `ownsStagedUpload` → map lookup (replay → `202`; other corpus/file → 409) →
    Task 3's filesystem steps → capacity check, insert and enqueue in one synchronous step.
    Eviction removes only terminal entries past `endedAt + replayWindowMs`.
  - Client: the entry map and rules of D8 (resolved/unresolved; `clickBootId` snapshotted at the
    click and used by pre-ack retries and their reconciliation; the first POST sends no
    `expectedBootId`; `412 boot_changed` handled before the general retry-4xx rule; retries with
    session/attempt recheck before each send, terminal wins, exact corpus match, outcome
    unknown kept until matching `done`/new attempt/sign-out and saved without its message, status
    checks on restore and inside `onopen` after the identity guard, deferred GET after the `202`).
- [ ] **Step 4: GREEN.** The Step 2 commands pass; `cd frontend && npx vite build`; then
  `cd frontend && E2E_FRONTEND_PORT=5190 npx playwright test tests/logs-stream.spec.ts tests/session.spec.ts --workers=1`
  (`logs-stream.spec.ts` after its migration).
- [ ] **Step 5: Commit**: `extraction: idempotent attempts with boot id, initiator-only events and session-safe rows (FE-73)`

---

### Task 5: Keyword expansion (PY-07)

Spec D9.

**Files:**
- Modify: `backend/scripts/keyword_search.py`: `_fetch_upstream_candidates` (`:318-354`,
  `with_rows`), `_crawl_direction` (`:391-489`); `_rank_candidate_ids` and
  `_collect_candidate_ids` unchanged.
- Modify: `dl_lit_project/dl_lit/OpenAlexScraper.py`: new `fetch_work_details_batch` (from
  `_fetch_batch`, `:307-356`), `fetch_referenced_work_details`, `fetch_citing_work_ids`
  (`:136-264`; select and mapping add `referenced_works_count,cited_by_count,publication_date`).
- Modify: `dl_lit_project/dl_lit/utils.py`: `openalex_request_json` (`:513`): `stop_event=None`,
  `billable=None`.
- Test: create `dl_lit_project/tests/test_keyword_expansion_batching.py`; update
  `dl_lit_project/tests/test_openalex_partial.py`
  (`test_keyword_citing_quota_keeps_the_partial_candidates`).

**Interfaces:**
- Produces: `fetch_work_details_batch(ids, rate_limiter, *, include_links, mailto, session=None, timeout=20, api_key=None, select=None, stop_event=None, billable=None, allow_redirects=True)`
  (`select=None` means the detail fields plus `publication_date`; the crawl passes the light
  rank select for the rank phase); `openalex_request_json(..., stop_event=None, billable=None)`:
  checks the event before each attempt and after `wait_if_needed`, sets it before raising
  `OpenAlexRateLimitExceeded`, and with `billable=True` takes the billable quota branch;
  `fetch_citing_work_ids(..., stop_event=None, billable=None)`;
  `_fetch_upstream_candidates(..., with_rows=False)` → ids, or `(ids, rows)` with `with_rows=True`.
- Consumes: nothing.

- [ ] **Step 1: Write the tests** (`test_keyword_expansion_batching.py`; the session's `get` is a
  recorder answering from a dict of fake works, honouring `per-page`):
  - three parents × 60 refs (150 unique), `max_related=30`: 2 light rank requests + 1 detail
    request (≤ 90 ids); `per-page` = id count; no id twice per phase; no dropped id in a detail
    request; each parent's 30 ids in `_rank_candidate_ids` order; a fourth parent with 10
    candidates gets no rank request and keeps `referenced_works` order;
  - `newest` ranks by `publication_date`; two parents without `referenced_works` → one refresh;
  - upstream, two parents: two `cites:` requests, no `openalex_id:`; `cited_by_count` reaches the
    items; the request carries the sort and the `max_related` cap; `W5` and
    `https://openalex.org/W5` give one item; crossref URL replaced/refused and 3xx not followed as
    phase 8;
  - at most 8 in flight; quota on the 3rd of 20 detail batches → no later submission, ≤ 7 others,
    partials and bare ids kept; a worker held in the limiter makes no `http.get` after another's
    quota error; a worker that set the event before its future completed → coordinator submits
    nothing new; a multipage citing fetch stops before page 2, and a 503 first attempt gets no
    retry after the stop;
  - a detail 3xx: that batch's ids get no rows, other batches continue; a daily-budget `429` on a
    detail batch raises without `time.sleep` and sets the event; a rank-phase quota stops with no
    detail request; a rank 503/3xx leaves ids unranked and the detail phase runs;
  - `processed` at depth 2 counts leaves;
  - legacy: `_fetch_upstream_candidates` without `with_rows` returns a list;
    `_collect_candidate_ids(..., direction='upstream')` returns `([], ids)`.
  - `test_openalex_partial.py` (plan pre-flight 1): the keyword-crawl quota cases
    (`test_keyword_expansion_stops_on_quota`, `test_keyword_detail_fetch_stops_on_quota`,
    `test_keyword_detail_quota_keeps_partial_details_and_stops_the_crawl` `:291`,
    `test_keyword_citing_quota_keeps_the_partial_candidates`) intercept the new batch path
    (`fetch_work_details_batch` / the crawl's citing call) instead of `fetch_referenced_work_details`
    and `_collect_candidate_ids`, and assert the quota stop, retained partials and bare ids, no
    detail fetch after a citing quota, and no next level; no test can reach the network. The
    promoted-seed cases (`test_seed_expand_*`) stay on their existing helpers, unchanged.
- [ ] **Step 2: RED.** `/home/jay/DT/dl_lit_project/.venv/bin/python -m pytest tests/test_keyword_expansion_batching.py tests/test_openalex_partial.py -q`:
  9 requests instead of 3, missing parameters.
- [ ] **Step 3: Implement** per D9: levels; downstream refresh → rank → detail phases, upstream
  one phase; one `ThreadPoolExecutor(8)` per crawl with `wait(FIRST_COMPLETED)`, completed-future
  inspection and a `stop_event` check before each refill; every crawl request with
  `billable=True`, `allow_redirects=False`, the stop event; apply parents in queue order with the
  spec's order and counts.
- [ ] **Step 4: GREEN.** The two files pass; then
  `/home/jay/DT/dl_lit_project/.venv/bin/python -m pytest tests/test_keyword_search_script.py tests/test_keyword_search.py tests/test_hygiene.py -q`.
  `awk '/^def _crawl_direction/,/^def expand_references_recursive/' backend/scripts/keyword_search.py | grep -c fetch_work_by_openalex_id`
  (from the worktree root) prints 0; `git grep --untracked -n "per-page=50" -- dl_lit_project/dl_lit/OpenAlexScraper.py`
  prints nothing.
- [ ] **Step 5: Commit**: `keyword search: level-batched expansion with one refilled pool and a shared quota stop (PY-07)`

---

### Task 6: Enrichment pool and source order (PY-08, PY-28)

Spec D10, D11.

**Files:**
- Modify: `backend/scripts/daemon/worker.py`: `do_enrich` (`:1274-1472`),
  `_attempt_raw_download` (`:1188-1208`), `_raw_download_and_record` (`:1210-1261`).
- Modify: `dl_lit_project/dl_lit/OpenAlexScraper.py`: `process_single_reference`
  (`:1228-1257` moves after `:1306-1330`).
- Test: create `dl_lit_project/tests/test_worker_enrich_pool.py` (reuse `_daemon` from
  `tests/test_worker_recovery.py:52`); extend `dl_lit_project/tests/test_hygiene.py`; migrate
  `tests/test_cli_download_leases.py` (`:804`, `:1200`: the `_attempt_raw_download` stubs become
  `download_ref` stubs returning a failure, so the real downloader is never reached) and
  `tests/test_download_path.py` (`:369`: the direct `_attempt_raw_download` call becomes
  `_raw_download_fetch` then `_record_raw_download`, keeping its raw failure-payload assertion);
  plan pre-flight 1.

**Interfaces:**
- Produces (`worker.py`): `_raw_download_fetch(entry) -> dict` (no DB; result or failure
  payload, staged path checked); `_record_raw_download(pending_work_id, fetched) -> tuple[bool, dict]`
  (main thread; today's result mapping); a pool task `_enrich_then_fetch(entry, …)` running
  `_tracked_enrich` then, on no match, the fetch in a second sequential `_item_running` context.
- Consumes: nothing from Task 5.

- [ ] **Step 1: Write the tests.**
  - `test_worker_enrich_pool.py`: `in_flight = 2`, A blocks, B, C, D instant → B, C, D finish
    while A blocks; a failed enrichment's `download_ref` runs on a pool thread and the next item is
    enriched meanwhile; every fake-DB method call is on the main thread; at most 2 run at once; a
    latch between fetch and record writes nothing and discards the staged file; four items with a
    download job enqueued after the first completes → the yield query runs before the refill and
    items 3 and 4 are released unstarted.
  - `test_hygiene.py` (fake searcher recording call order): Crossref match → step 8, no
    `s2_match`; no Crossref match + S2 match → step 8 then `s2_match`, S2 result returned; DOI hit
    → neither; Crossref API error + S2 match → `matched`; both empty with a Crossref API error →
    `api_error`; OpenAlex fallback enabled → steps 1–7 and 9 before `s2_match`.
- [ ] **Step 2: RED.** `/home/jay/DT/dl_lit_project/.venv/bin/python -m pytest tests/test_worker_enrich_pool.py tests/test_hygiene.py -q`:
  C waits for A; the fetch runs on the main thread; `s2_match` comes first.
- [ ] **Step 3: Implement** D10 (one executor, first `in_flight` items without a yield check,
  then yield queries before each refill; all DB calls on the main thread; staged file discarded
  on every outcome) and D11 (order only; payload builder, gates and diagnostics unchanged).
- [ ] **Step 4: GREEN.** The two files pass; then
  `/home/jay/DT/dl_lit_project/.venv/bin/python -m pytest tests/test_cli_download_leases.py tests/test_download_path.py tests/test_hung_items.py tests/test_worker_enrich_no_expansion.py tests/test_worker_watchdog.py tests/test_worker_recovery.py -q`
  (including `test_cli_download_leases.py:787`). `git grep --untracked -n "RAG_FEEDER_ENRICH_WAVE_SIZE" -- backend/scripts`
  finds only the in-flight cap.
- [ ] **Step 5: Commit**: `worker: refilled enrich pool with network-only threads; Crossref/OpenAlex before Semantic Scholar (PY-08, PY-28)`

---

## Final verification (controller, after all tasks)

- From `dl_lit_project`: `/home/jay/DT/dl_lit_project/.venv/bin/python -m pytest tests -q`: all pass.
- `cd backend && npm test -- --maxWorkers=2`: all pass (compare with a `5260a9e` baseline before
  blaming a time-out).
- `cd frontend && npx vite build`, then the CI list from `.github/workflows/ci.yml` with
  `E2E_FRONTEND_PORT=5190 npx playwright test <list> --workers=1`: all pass.
- The spec's Acceptance greps hold.
- `git diff 5260a9e --stat` shows no compose, Caddy or CI file; the only DDL is D1's table, index
  and triggers.
- The inventory's phase 10 section records BE-03, BE-11 residual, BE-35, BE-47, PY-07, PY-08,
  PY-28, FE-72, FE-73 and BE-60 as done, and BE-56, BE-57, FE-69, FE-70 as open follow-ups.
