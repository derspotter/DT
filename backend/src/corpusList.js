// Corpus listing (GET /api/corpus) in SQL on the shared connection.
//
// Ported from backend/scripts/corpus_list.py, which stays in the repo as the
// oracle for tests/corpus-list.test.js: the item shape, filter, sort orders,
// status buckets and provenance labels must stay byte-for-byte equal to what
// the script prints. Filtering, counting, sorting and paging happen in SQL;
// labels are computed in JS for the returned page only, except for the `seed`
// sort, whose key is the label itself. Their lookups (PDF metadata, search
// runs, seed markers) are read for the keys those rows name only.
//
// The text sort and search keys are precomputed in work_sort_keys (one row per
// work, refreshed in the background by refreshWorkSortKeys); a stale or
// missing key falls back to the JS function, so results never depend on the
// refresh, only the speed does.
import { tableExists } from './dbHelpers.js'
import { readWorkStateCounts, bucketCounts, corpusIsSmall, memoised, noteCommittedState, SMALL_CORPUS_LIMIT } from './pipelineReads.js'

export const CORPUS_SORT_KEYS = ['title', 'authors', 'year', 'added', 'source', 'seed', 'metadata', 'download']

// --- Python semantics helpers ------------------------------------------------

function pyTruthy(value) {
  if (value === null || value === undefined || value === false || value === 0 || value === '') return false
  if (Array.isArray(value) || Buffer.isBuffer(value)) return value.length > 0
  if (typeof value === 'object') return Object.keys(value).length > 0
  return true
}

function pyStr(value) {
  if (typeof value === 'string') return value
  if (value === null || value === undefined) return 'None'
  if (value === true) return 'True'
  if (value === false) return 'False'
  if (typeof value === 'object' && !Buffer.isBuffer(value)) return JSON.stringify(value)
  return String(value)
}

// str.strip(): Python's whitespace set, which unlike String#trim keeps U+FEFF
// (seen as a leading BOM in live author lists) and strips U+001C..U+001F, U+0085.
const PY_WS = '\\t\\n\\x0b\\x0c\\r\\x1c-\\x1f \\x85\\xa0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'
const PY_STRIP_RE = new RegExp(`^[${PY_WS}]+|[${PY_WS}]+$`, 'g')
const pyStrip = (text) => text.replace(PY_STRIP_RE, '')
// int() strips the same set minus the separators U+001C..U+001F, which it rejects.
const PY_INT_WS = '\\t\\n\\x0b\\x0c\\r \\x85\\xa0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'
const PY_INT_STRIP_RE = new RegExp(`^[${PY_INT_WS}]+|[${PY_INT_WS}]+$`, 'g')

// `a or b or c` returns the first truthy operand, else the last one.
function pyOr(...values) {
  for (const value of values) if (pyTruthy(value)) return value
  return values[values.length - 1]
}

// `str(x or "")`
const strOrEmpty = (value) => (pyTruthy(value) ? pyStr(value) : '')

// int(value) as normalize_year/normalize_id use it: non-numbers become 0.
function pyInt(value) {
  if (value === null || value === undefined) return 0
  if (typeof value === 'number') return Number.isFinite(value) ? Math.trunc(value) : 0
  if (typeof value === 'bigint') return Number(value)
  if (typeof value === 'string') {
    const text = value.replace(PY_INT_STRIP_RE, '')
    // int() takes any Unicode decimal digit (U+FF11, U+0661, ...), not just ASCII.
    if (!/^[+-]?\p{Nd}+(?:_\p{Nd}+)*$/u.test(text)) return 0
    return Number(Array.from(text.replace(/_/g, ''), (ch) => (/\p{Nd}/u.test(ch) ? String(digitValue(ch)) : ch)).join(''))
  }
  return 0
}

// Decimal digits come in aligned runs of ten (0..9), so a digit's value is its
// distance from the start of its contiguous \p{Nd} run, modulo 10.
function digitValue(ch) {
  const cp = ch.codePointAt(0)
  let start = cp
  while (/\p{Nd}/u.test(String.fromCodePoint(start - 1))) start -= 1
  return (cp - start) % 10
}

// Python orders strings by code point; JS `<` by UTF-16 unit. They disagree
// only when an astral character (surrogate pair) meets U+E000..U+FFFF.
function comparePyStrings(a, b) {
  const n = Math.min(a.length, b.length)
  for (let i = 0; i < n; i += 1) {
    const x = a.charCodeAt(i)
    const y = b.charCodeAt(i)
    if (x !== y) {
      const sx = x >= 0xd800 && x <= 0xdfff
      const sy = y >= 0xd800 && y <= 0xdfff
      if (sx !== sy) return sx ? 1 : -1
      return x - y
    }
  }
  return a.length - b.length
}

function parseJson(raw) {
  try {
    return { ok: true, value: JSON.parse(raw) }
  } catch {
    return { ok: false }
  }
}

// Path(value).stem
function pathStem(value) {
  const parts = String(value).split('/').filter((part) => part !== '' && part !== '.')
  const name = parts.length ? parts[parts.length - 1] : ''
  const dot = name.lastIndexOf('.')
  return dot > 0 && dot < name.length - 1 ? name.slice(0, dot) : name
}

// --- Sort / filter keys (registered as SQL functions) ------------------------

// _authors_sort_key: first non-blank author of a JSON list, else the string.
function authorsSortKey(raw) {
  let value = raw
  if (typeof value === 'string') {
    const parsed = parseJson(value)
    if (!parsed.ok) return pyStrip(value).toLowerCase()
    value = parsed.value
  }
  if (Array.isArray(value)) {
    for (const name of value) {
      const text = pyStrip(strOrEmpty(name))
      if (text) return text.toLowerCase()
    }
    return ''
  }
  return pyStrip(strOrEmpty(value)).toLowerCase()
}

// _searchable_text: title, authors and venue joined by spaces, lowercased.
function searchableText(title, authors, source) {
  return [title, authors, source].filter(pyTruthy).map(pyStr).join(' ').toLowerCase()
}

const registeredDbs = new WeakSet()

// SQLite's lower() and LIKE only fold ASCII; the script lowercases with
// Python's str.lower(), so the keys that need it run as JS functions.
function registerFunctions(db) {
  if (registeredDbs.has(db)) return
  const opts = { deterministic: true }
  db.function('dt_corpus_lower', opts, (value) => strOrEmpty(value).toLowerCase())
  db.function('dt_corpus_authors_key', opts, (value) => authorsSortKey(value))
  db.function('dt_corpus_int', opts, (value) => pyInt(value))
  db.function('dt_corpus_search_text', opts, (title, authors, source) => searchableText(title, authors, source))
  registeredDbs.add(db)
}

// status_from_row, download state first.
// trim() set = Python's str.isspace() characters. lower() folding only ASCII is
// exact here: no non-ASCII character lowercases into these status words.
const WS = 'char(9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 133, 160, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8199, 8200, 8201, 8202, 8232, 8233, 8239, 8287, 12288)'
const META = `lower(trim(COALESCE(w.metadata_status, ''), ${WS}))`
const DOWNLOAD = `lower(trim(COALESCE(w.download_status, ''), ${WS}))`
const STATUS_SQL = `CASE
  WHEN ${DOWNLOAD} = 'downloaded' THEN 'downloaded'
  WHEN ${DOWNLOAD} IN ('queued', 'in_progress') THEN 'queued_download'
  WHEN ${DOWNLOAD} = 'failed' THEN 'failed_download'
  WHEN ${META} = 'in_progress' THEN 'enriching'
  WHEN ${META} = 'failed' THEN 'failed_enrichment'
  WHEN ${META} = 'matched' THEN 'matched'
  ELSE 'raw' END`

// normalize_year without a JS call for the common integer/NULL cases.
const YEAR_SQL = "CASE WHEN typeof(w.year) = 'integer' THEN w.year WHEN w.year IS NULL THEN 0 ELSE dt_corpus_int(w.year) END"

// True when a raw `ORDER BY w.year DESC` orders like normalize_year: every year
// is an integer or NULL, and none is <= 0 (normalize_year maps NULL to 0, so a
// 0 or negative year must tie with / sort below NULL, which the raw order does
// not do). The <= 0 test is a range seek on idx_works_year_id; the type test
// scans works once per data change (memoised: a whole-table property).
function rawYearOrderMatches(db) {
  return memoised(db, 'raw-year-order', () => !db.prepare(`SELECT
      EXISTS (SELECT 1 FROM works WHERE year <= 0)
      OR EXISTS (SELECT 1 FROM works WHERE typeof(year) NOT IN ('integer', 'null')) AS bad`).get().bad)
}

// A precomputed key of work_sort_keys with its JS function as the fallback.
// The correlated scalar lookup needs no join, so it drops into every query
// shape without changing its FROM clause; COALESCE evaluates the fallback only
// for a stale (NULL) or missing key.
function storedKey(hasKeys, column, fallback) {
  return hasKeys ? `COALESCE((SELECT k.${column} FROM work_sort_keys k WHERE k.work_id = w.id), ${fallback})` : fallback
}

// Status words change on every worker step, so they get no stored key: ASCII
// text (byte length equal to character length) takes SQLite's lower(), which
// equals str.lower() there; NULL, numbers and non-ASCII text take the JS function.
const asciiLower = (x) => `CASE WHEN typeof(${x}) = 'text' AND length(CAST(${x} AS BLOB)) = length(${x}) THEN lower(${x}) ELSE dt_corpus_lower(${x}) END`

function sortExpression(column, addedSql, hasKeys) {
  switch (column) {
    case 'title': return storedKey(hasKeys, 'title_key', 'dt_corpus_lower(w.title)')
    case 'authors': return storedKey(hasKeys, 'authors_key', 'dt_corpus_authors_key(w.authors)')
    case 'year': return YEAR_SQL
    // str(added_at or ""): ISO timestamps sort lexically.
    case 'added': return `CASE WHEN ${addedSql} IS NULL OR ${addedSql} = '' THEN '' ELSE CAST(${addedSql} AS TEXT) END`
    case 'source': return storedKey(hasKeys, 'source_key', 'dt_corpus_lower(w.source)')
    case 'metadata': return asciiLower('w.metadata_status')
    case 'download': return asciiLower('w.download_status')
    default: return null
  }
}

// --- Stored sort/search keys (work_sort_keys) ----------------------------------

// Plain-SQL triggers (no custom function), so Python's sqlite3 writers keep the
// keys stale-marked without any change. Delete-then-insert, never OR REPLACE /
// OR IGNORE: an outer INSERT OR IGNORE / UPDATE OR IGNORE imposes its conflict
// policy on the trigger's statements and could otherwise leave an old key.
const WORK_SORT_KEYS_DDL = `
  CREATE TABLE IF NOT EXISTS work_sort_keys (work_id INTEGER PRIMARY KEY, title_key TEXT, authors_key TEXT, source_key TEXT, search_text TEXT);
  CREATE INDEX IF NOT EXISTS idx_work_sort_keys_stale ON work_sort_keys(work_id) WHERE search_text IS NULL;
  CREATE TRIGGER IF NOT EXISTS trg_work_sort_keys_ai AFTER INSERT ON works BEGIN
    DELETE FROM work_sort_keys WHERE work_id = NEW.id;
    INSERT INTO work_sort_keys (work_id) VALUES (NEW.id);
  END;
  CREATE TRIGGER IF NOT EXISTS trg_work_sort_keys_au AFTER UPDATE OF id, title, authors, source ON works
  WHEN OLD.id IS NOT NEW.id OR OLD.title IS NOT NEW.title OR OLD.authors IS NOT NEW.authors OR OLD.source IS NOT NEW.source BEGIN
    DELETE FROM work_sort_keys WHERE work_id IN (OLD.id, NEW.id);
    INSERT INTO work_sort_keys (work_id) VALUES (NEW.id);
  END;
  CREATE TRIGGER IF NOT EXISTS trg_work_sort_keys_ad AFTER DELETE ON works BEGIN
    DELETE FROM work_sort_keys WHERE work_id = OLD.id;
  END;
`

// Creates the key table and its triggers, and adds one stale row for every
// work that has none (one indexed pass, no JS function). Schema setup only.
export function ensureWorkSortKeys(db) {
  if (!tableExists(db, 'works')) return
  db.exec(WORK_SORT_KEYS_DDL)
  db.exec('INSERT INTO work_sort_keys (work_id) SELECT id FROM works WHERE id NOT IN (SELECT work_id FROM work_sort_keys)')
}

const STALE_PROBE = 'SELECT 1 FROM work_sort_keys WHERE search_text IS NULL LIMIT 1'
const isBusy = (error) => typeof error?.code === 'string' && error.code.startsWith('SQLITE_BUSY')
const REFRESH_LIMIT = 1000
const asNumber = (value) => (typeof value === 'bigint' ? Number(value) : value)

// Runs fn with busy_timeout 0 and restores the connection's timeout after, so
// a held lock fails at once instead of blocking the event loop.
function withoutBusyWait(db, fn) {
  const priorBusyTimeout = db.pragma('busy_timeout', { simple: true })
  db.pragma('busy_timeout = 0')
  try {
    return fn()
  } finally {
    db.pragma(`busy_timeout = ${Number(priorBusyTimeout)}`)
  }
}

// The background job's delayed probe: { stale, busy }, never waiting on a lock.
function probeStaleWorkSortKeys(db) {
  try {
    return withoutBusyWait(db, () => ({ stale: tableExists(db, 'work_sort_keys') && Boolean(db.prepare(STALE_PROBE).get()), busy: false }))
  } catch (error) {
    if (isBusy(error)) return { stale: false, busy: true }
    throw error
  }
}

// Computes up to `limit` (1..1000; anything else means 1000) stale keys in one
// write transaction, with no lock wait: a held write lock answers
// { busy: true } at once.
export function refreshWorkSortKeys(db, { limit = REFRESH_LIMIT } = {}) {
  const requested = Math.trunc(Number(limit))
  const batchLimit = Number.isFinite(requested) && requested >= 1 ? Math.min(requested, REFRESH_LIMIT) : REFRESH_LIMIT
  return withoutBusyWait(db, () => refreshBatch(db, batchLimit))
}

function refreshBatch(db, limit) {
  try {
    if (!tableExists(db, 'work_sort_keys')) return { updated: 0, busy: false, remaining: false }
    const batch = db.transaction(() => {
      // work_id is read and bound as a BigInt: an INTEGER PRIMARY KEY above
      // 2^53 would otherwise round to a neighbour's id. The text columns get
      // the number the listing's fallback functions see, so the keys match.
      const stale = db.prepare(`SELECT k.work_id, w.id AS id, w.title, w.authors, w.source
        FROM work_sort_keys k LEFT JOIN works w ON w.id = k.work_id
        WHERE k.search_text IS NULL LIMIT ?`).safeIntegers(true).all(limit)
      const update = db.prepare('UPDATE work_sort_keys SET title_key = ?, authors_key = ?, source_key = ?, search_text = ? WHERE work_id = ?')
      const drop = db.prepare('DELETE FROM work_sort_keys WHERE work_id = ?')
      let written = 0
      for (const row of stale) {
        const title = asNumber(row.title)
        const authors = asNumber(row.authors)
        const source = asNumber(row.source)
        // A key whose work is gone (no trigger removed it) is dropped, so it
        // cannot keep the job busy.
        if (row.id === null) written += drop.run(row.work_id).changes
        else written += update.run(strOrEmpty(title).toLowerCase(), authorsSortKey(authors), strOrEmpty(source).toLowerCase(), searchableText(title, authors, source), row.work_id).changes
      }
      // `updated` counts rows actually written, so a batch that changed
      // nothing never counts as progress.
      return { updated: written, busy: false, remaining: Boolean(db.prepare(STALE_PROBE).get()) }
    })
    return batch.immediate()
  } catch (error) {
    if (isBusy(error)) return { updated: 0, busy: true, remaining: true }
    throw error
  }
}

// Background fill: after a committed batch that wrote rows and left stale
// ones, the next one runs on setImmediate (requests are served in between).
// Startup, an idle table, a batch that wrote nothing and SQLITE_BUSY (batch or
// probe) all go through the unref'd delayed poll, whose probe is an index
// lookup run without lock wait, so a held lock never blocks the event loop or
// causes a hot retry loop. Any other error logs its code and stack once, then
// backs off (pollMs doubling, at most 10 min) with a repeat count in each
// later log line, until a batch or an idle probe succeeds.
const MAX_BACKOFF_MS = 10 * 60 * 1000
export function startWorkSortKeyRefresh(db, { pollMs = 5000 } = {}) {
  let stopped = false
  let immediate = null
  let timer = null
  let failures = 0
  const later = () => {
    const delay = failures ? Math.min(pollMs * 2 ** (failures - 1), MAX_BACKOFF_MS) : pollMs
    timer = setTimeout(poll, delay)
    timer.unref?.()
  }
  const failed = (step, error) => {
    failures += 1
    const code = error?.code ?? 'no code'
    if (failures === 1) {
      console.error(`[work-sort-keys] ${step} failed (${code}):`, error?.stack ?? String(error))
    } else {
      const next = Math.min(pollMs * 2 ** (failures - 1), MAX_BACKOFF_MS)
      console.error(`[work-sort-keys] ${step} failed again (${code}, repeat ${failures}): ${error?.message ?? error}; next attempt in ${next / 1000} s`)
    }
  }
  const run = () => {
    immediate = null
    if (stopped) return
    let result
    try {
      result = refreshWorkSortKeys(db)
      // Only a batch that actually ran resets the backoff; a busy one did nothing.
      if (!result.busy) failures = 0
    } catch (error) {
      failed('refresh', error)
      result = { updated: 0, busy: false, remaining: false }
    }
    if (!result.busy && result.remaining && result.updated > 0) {
      immediate = setImmediate(run)
      immediate.unref?.()
    } else {
      later()
    }
  }
  function poll() {
    timer = null
    if (stopped) return
    let stale = false
    try {
      const probe = probeStaleWorkSortKeys(db)
      stale = probe.stale
      if (!stale && !probe.busy) failures = 0
    } catch (error) {
      failed('probe', error)
    }
    if (stale) run()
    else later()
  }
  later()
  return {
    stop() {
      stopped = true
      if (immediate) clearImmediate(immediate)
      if (timer) clearTimeout(timer)
      immediate = null
      timer = null
    }
  }
}

// --- Provenance labels (one-to-one ports of the script's loaders) -------------

const labelKey = (corpusId, key) => `${corpusId === null || corpusId === undefined ? 'None' : corpusId}\u0000${key}`

function firstAuthor(raw) {
  if (!pyTruthy(raw)) return ''
  const parsed = parseJson(raw)
  if (!parsed.ok) return pyStrip(pyStr(raw))
  if (Array.isArray(parsed.value)) {
    const names = parsed.value.filter((name) => pyStrip(strOrEmpty(name))).map((name) => pyStrip(pyStr(name)))
    if (!names.length) return ''
    return names.length === 1 ? names[0] : `${names[0]} et al.`
  }
  return pyStrip(pyStr(parsed.value))
}

// Labels for the given (stripped) keys only. The stored key gets the same
// normalization in JS (str.strip(), as the script does), so the read is the
// corpus's rows (a primary-key range when scoped) in rowid order, today's scan
// order: when two padded keys normalize alike, the same row wins (last set).
function loadPdfSourceLabels(db, corpusId, keys) {
  const labels = new Map()
  if (!keys.size || !tableExists(db, 'ingest_source_metadata')) return labels
  const rows = corpusId === null || corpusId === undefined
    ? db.prepare(`
        SELECT corpus_id, ingest_source, title, authors, source_pdf
        FROM ingest_source_metadata
        WHERE (? IS NULL OR corpus_id = ?)
        ORDER BY rowid
  `).all(corpusId, corpusId)
    : db.prepare(`
        SELECT corpus_id, ingest_source, title, authors, source_pdf
        FROM ingest_source_metadata
        WHERE corpus_id = ?
        ORDER BY rowid
  `).all(corpusId)
  for (const row of rows) {
    const key = pyStrip(strOrEmpty(row.ingest_source))
    if (!key || !keys.has(key)) continue
    let label = pyOr(row.title, pyTruthy(row.source_pdf) ? pathStem(pyStr(row.source_pdf)) : '', key)
    const author = firstAuthor(row.authors)
    if (author) label = `${label} — ${author}`
    labels.set(labelKey(row.corpus_id, key), label)
    labels.set(labelKey(null, key), label)
  }
  return labels
}

// A search key in canonical integer form binds as a JSON number, so it meets
// the INTEGER id; any other text binds as itself (it can only match a row
// whose pyStr(id) is that text, which the map lookup decides as before).
const INTEGER_TEXT = /^-?(?:0|[1-9][0-9]*)$/
const searchKeyParam = (key) => (INTEGER_TEXT.test(key) && Number.isSafeInteger(Number(key)) ? Number(key) : key)

function loadSearchSourceLabels(db, keys) {
  const labels = new Map()
  if (!keys.size || !tableExists(db, 'search_runs')) return labels
  const rows = db.prepare('SELECT id, query FROM search_runs WHERE id IN (SELECT value FROM json_each(?))')
    .all(JSON.stringify([...keys].map(searchKeyParam)))
  for (const row of rows) {
    labels.set(pyStr(row.id), pyOr(row.query, `Search #${pyStr(row.id)}`))
  }
  return labels
}

const pdfLabel = (labels, corpusId, key) => pyOr(labels.get(labelKey(corpusId, key)), labels.get(labelKey(null, key)))

// The newest seed marker of each given work (first wins; of equal marked_at
// the later-inserted row, as in corpus_list.py). Labels are added afterwards,
// once the pdf and search keys the markers name are loaded.
function loadSeedMarkers(db, corpusId, workIds) {
  const markers = new Map()
  if (!workIds.length || !tableExists(db, 'seed_candidates_in_corpus')) return markers
  const rows = db.prepare(`
        SELECT work_id, source_type, source_key, marked_at
        FROM seed_candidates_in_corpus
        WHERE corpus_id = ?
          AND work_id IS NOT NULL
          AND work_id IN (SELECT value FROM json_each(?))
        ORDER BY marked_at DESC, rowid DESC
  `).all(corpusId, JSON.stringify(workIds))
  for (const row of rows) {
    const workId = pyInt(row.work_id)
    if (!workId || markers.has(workId)) continue
    markers.set(workId, { sourceType: pyStrip(strOrEmpty(row.source_type)).toLowerCase(), sourceKey: pyStrip(strOrEmpty(row.source_key)) })
  }
  return markers
}

function labelSeedProvenance(markers, corpusId, pdfLabels, searchLabels) {
  const provenance = new Map()
  for (const [workId, { sourceType, sourceKey }] of markers) {
    let label
    if (sourceType === 'pdf') label = pyOr(pdfLabel(pdfLabels, corpusId, sourceKey), sourceKey)
    else if (sourceType === 'search') label = pyOr(searchLabels.get(sourceKey), `Search #${sourceKey}`)
    else label = sourceKey
    provenance.set(workId, { source_type: sourceType, source_key: sourceKey, source_label: label })
  }
  return provenance
}

// The label lookups sourceLabelForWork needs for `rows` (the page, or the whole
// filtered set for the seed sort): their markers first, then the pdf and
// search keys the rows and markers name. Keys are collected for every path a
// row could take, a superset of the one sourceLabelForWork picks.
function loadLabelLookups(db, corpusId, rows) {
  const workIds = [...new Set(rows.map((row) => pyInt(row.id)).filter(Boolean))]
  const markers = loadSeedMarkers(db, corpusId, workIds)
  const pdfKeys = new Set()
  const searchKeys = new Set()
  for (const row of rows) {
    const originKey = pyStrip(strOrEmpty(row.origin_key))
    if (originKey.startsWith('search:')) searchKeys.add(originKey.slice('search:'.length))
    else if (originKey) pdfKeys.add(originKey)
    if (row.run_id !== null && row.run_id !== undefined) searchKeys.add(pyStr(row.run_id))
  }
  for (const { sourceType, sourceKey } of markers.values()) {
    if (sourceType === 'pdf') pdfKeys.add(sourceKey)
    else if (sourceType === 'search') searchKeys.add(sourceKey)
  }
  const pdfLabels = loadPdfSourceLabels(db, corpusId, pdfKeys)
  const searchLabels = loadSearchSourceLabels(db, searchKeys)
  return { pdfLabels, searchLabels, provenance: labelSeedProvenance(markers, corpusId, pdfLabels, searchLabels) }
}

function sourceLabelForWork(row, corpusId, { pdfLabels, searchLabels, provenance }) {
  const workId = pyInt(row.id)
  if (provenance.has(workId)) return provenance.get(workId)

  const originKey = pyStrip(strOrEmpty(row.origin_key))
  const originType = pyStrip(strOrEmpty(row.origin_type)).toLowerCase()
  const runId = row.run_id

  if (originType === 'bibtex_import' || originKey.endsWith('/metadata.bib')) {
    return { source_type: '', source_key: '', source_label: '' }
  }
  if (originKey.startsWith('search:')) {
    const searchKey = originKey.slice('search:'.length)
    return { source_type: 'search', source_key: searchKey, source_label: pyOr(searchLabels.get(searchKey), `Search #${searchKey}`) }
  }
  if (runId !== null && runId !== undefined) {
    const searchKey = pyStr(runId)
    return { source_type: 'search', source_key: searchKey, source_label: pyOr(searchLabels.get(searchKey), `Search #${searchKey}`) }
  }
  if (originKey) {
    const label = pdfLabel(pdfLabels, corpusId, originKey)
    if (pyTruthy(label)) return { source_type: 'pdf', source_key: originKey, source_label: label }
    return { source_type: originType || 'source', source_key: originKey, source_label: originKey }
  }
  if (pyTruthy(row.source_pdf)) {
    return { source_type: 'pdf', source_key: pyStr(row.source_pdf), source_label: pathStem(pyStr(row.source_pdf)) }
  }
  return { source_type: '', source_key: '', source_label: pyOr(row.metadata_source, row.source, '') }
}

// --- Listing -------------------------------------------------------------------

const nonNegInt = (value, fallback) => {
  const n = Math.trunc(Number(value))
  return Number.isFinite(n) ? Math.max(n, 0) : fallback
}

function stageTotals(counts) {
  const get = (status) => counts[status] || 0
  return {
    raw: get('raw') + get('extract_references_from_pdf') + get('pending'),
    metadata: get('matched') + get('queued_download') + get('enriching'),
    downloaded: get('downloaded'),
    failed_enrichment: get('failed_enrichment'),
    failed_download: get('failed_download')
  }
}

// The STATUS_SQL buckets each stage filter covers (the stageTotals keys).
const STAGE_STATUSES = {
  raw: ['raw'],
  metadata: ['matched', 'queued_download', 'enriching'],
  downloaded: ['downloaded'],
  failed_enrichment: ['failed_enrichment'],
  failed_download: ['failed_download']
}

// The statuses a stage filter keeps, or null for all stages (unknown values).
export function corpusStageStatuses(stage) {
  return Object.hasOwn(STAGE_STATUSES, stage) ? STAGE_STATUSES[stage] : null
}

const readTransactions = new WeakMap()

// One read transaction per listing: in WAL mode every statement inside sees the
// same snapshot, so counts, ids and page rows cannot disagree when a worker or
// a membership removal commits in between.
//
// options.smallCorpusLimit (default SMALL_CORPUS_LIMIT) is the member count up
// to which a corpus is read through corpus_works instead of the works-wide
// index paths; tests lower it to exercise the large-corpus branch on fixtures.
export function listCorpus(db, options = {}) {
  registerFunctions(db)
  // Lets the memoised reads inside the read transaction be stored.
  noteCommittedState(db)
  let read = readTransactions.get(db)
  if (!read) {
    read = db.transaction(readCorpus)
    readTransactions.set(db, read)
  }
  return read(db, options)
}

function readCorpus(db, { corpusId = null, limit = 200, offset = 0, q = '', sort = '', stage = '', smallCorpusLimit = SMALL_CORPUS_LIMIT } = {}) {
  const scoped = corpusId !== null && corpusId !== undefined
  const emptyCounts = {}
  if (!tableExists(db, 'works')) {
    return { items: [], total: 0, stage_total: 0, stage_totals: stageTotals(emptyCounts), status_counts: emptyCounts }
  }

  const pageLimit = nonNegInt(limit, 200)
  const pageOffset = nonNegInt(offset, 0)
  const needle = pyStrip(strOrEmpty(q)).toLowerCase()
  const addedSql = scoped ? 'cw.added_at' : 'w.created_at'

  const where = []
  const params = []
  if (scoped) {
    where.push('cw.corpus_id = ?')
    params.push(corpusId)
  }
  const hasKeys = tableExists(db, 'work_sort_keys')
  if (needle) {
    where.push(`instr(${storedKey(hasKeys, 'search_text', 'dt_corpus_search_text(w.title, w.authors, w.source)')}, ?) > 0`)
    params.push(needle)
  }
  const fromOf = (terms) => `FROM works w ${scoped ? 'JOIN corpus_works cw ON cw.work_id = w.id' : ''} ${terms.length ? `WHERE ${terms.join(' AND ')}` : ''}`
  // The counts keep the corpus + q scope; only the page queries take the
  // stage term, built from literals so it binds no parameter. Any other stage
  // value means all stages.
  const stageKey = Object.hasOwn(STAGE_STATUSES, stage) ? stage : ''
  const stageTerm = stageKey ? `${STATUS_SQL} IN (${STAGE_STATUSES[stageKey].map((s) => `'${s}'`).join(', ')})` : ''
  const pageWhere = stageTerm ? [...where, stageTerm] : where
  const countFrom = fromOf(where)
  const from = fromOf(pageWhere)

  let statusCounts = {}
  let total = 0
  if (needle) {
    // The q filter is a per-row test (the stored search key, or the
    // dt_corpus_search_text UDF for a stale row), so the filtered counts need
    // their own GROUP BY over the filtered rows.
    for (const row of db.prepare(`SELECT ${STATUS_SQL} AS status, COUNT(*) AS n ${countFrom} GROUP BY 1`).all(...params)) {
      statusCounts[row.status] = row.n
      total += row.n
    }
  } else {
    statusCounts = bucketCounts(readWorkStateCounts(db, scoped ? corpusId : null, { smallCorpusLimit })).status_counts
    for (const n of Object.values(statusCounts)) total += n
  }

  const rawSort = pyStrip(strOrEmpty(sort)).toLowerCase()
  const colon = rawSort.indexOf(':')
  const column = colon === -1 ? rawSort : rawSort.slice(0, colon)
  const direction = colon === -1 ? '' : rawSort.slice(colon + 1)
  const reverse = direction !== 'asc'

  const labelCorpus = scoped ? corpusId : null
  let lookups

  const columns = `w.id, w.title, w.authors, w.year, ${addedSql} AS added_at, w.source, w.publisher, w.type,
    w.origin_type, w.origin_key, w.run_id, w.source_pdf, w.metadata_source, ${STATUS_SQL} AS status,
    w.metadata_status, w.download_status, w.doi, w.openalex_id, w.file_path`

  let rows
  if (column === 'seed') {
    // The label comes from four tables with precedence, so it is computed in
    // JS over the filtered set's provenance columns and only the page is
    // fetched in full.
    const light = db.prepare(`SELECT w.id, w.origin_type, w.origin_key, w.run_id, w.source_pdf, w.metadata_source, w.source ${from}`).all(...params)
    // The sort key is the label, so the lookups cover the whole filtered set
    // (a superset of the page), read once for this request.
    lookups = loadLabelLookups(db, labelCorpus, light)
    const keyed = light.map((row) => ({ id: row.id, key: strOrEmpty(sourceLabelForWork(row, corpusId, lookups).source_label).toLowerCase() }))
    keyed.sort((a, b) => {
      const byKey = comparePyStrings(a.key, b.key)
      if (byKey !== 0) return reverse ? -byKey : byKey
      return pyInt(b.id) - pyInt(a.id)
    })
    const ids = keyed.slice(pageOffset, pageOffset + pageLimit).map((row) => row.id)
    if (!ids.length) {
      rows = []
    } else {
      // One JSON parameter instead of one per id: pages may exceed SQLite's
      // bound-variable limit.
      const fetched = db.prepare(`SELECT ${columns} ${from} ${pageWhere.length ? 'AND' : 'WHERE'} w.id IN (SELECT value FROM json_each(?))`)
        .all(...params, JSON.stringify(ids))
      const byId = new Map(fetched.map((row) => [row.id, row]))
      // filter(Boolean): never throw on a row gone missing (the transaction
      // already prevents that on a WAL database).
      rows = ids.map((id) => byId.get(id)).filter(Boolean)
    }
  } else {
    const key = sortExpression(column, addedSql, hasKeys)
    const dir = reverse ? 'DESC' : 'ASC'
    // Every non-corpus page term (q, stage); the corpus term is first when scoped.
    const rest = pageWhere.slice(scoped ? 1 : 0).map((t) => ` AND ${t}`).join('')
    let sql
    let args = params
    if (!key && !(scoped && corpusIsSmall(db, corpusId, smallCorpusLimit)) && rawYearOrderMatches(db)) {
      // Unknown/absent sort on a large corpus or all works: newest year
      // first, then newest id. With only positive integer/NULL years,
      // normalize_year orders as the value itself (NULL -> 0 sorts last in
      // DESC, as NULL does), so idx_works_year_id yields rows in order and the
      // scan stops after LIMIT; membership is an EXISTS probe and added_at a
      // lookup for the returned rows only. Small corpora take the JOIN +
      // YEAR_SQL sort below: sorting a few thousand members is cheaper than
      // walking the works index past every non-member.
      if (scoped) {
        const member = 'FROM corpus_works cw WHERE cw.corpus_id = ? AND cw.work_id = w.id'
        sql = `SELECT ${columns.replace(`${addedSql} AS added_at`, `(SELECT cw.added_at ${member}) AS added_at`)}
          FROM works w WHERE EXISTS (SELECT 1 ${member})${rest}`
        args = [corpusId, ...params]
      } else {
        sql = `SELECT ${columns} ${from}`
      }
      sql += ' ORDER BY w.year DESC, w.id DESC'
    } else if (column === 'added' && scoped &&
        !db.prepare("SELECT 1 FROM corpus_works WHERE corpus_id = ? AND added_at = '' LIMIT 1").get(corpusId)) {
      // Raw added_at orders like str(added_at or "") for timestamp text: NULL
      // sorts lowest as '' does, but raw order splits NULL from '', which the
      // script ties, so a member with added_at = '' (an index-served probe)
      // sends the sort to the CASE below. Driving from corpus_works lets
      // idx_corpus_works_added serve the order; cw.work_id equals w.id.
      sql = `SELECT ${columns} FROM corpus_works cw JOIN works w ON w.id = cw.work_id WHERE ${pageWhere.join(' AND ')}
        ORDER BY cw.added_at ${dir}, cw.work_id DESC`
    } else {
      // Text/REAL/BLOB years take dt_corpus_int via YEAR_SQL. Explicit sorts tie-break
      // on id descending, as the script's two-pass stable sort does.
      sql = `SELECT ${columns} ${from} ORDER BY ${key ? `${key} ${dir}` : `${YEAR_SQL} DESC`}, w.id DESC`
    }
    rows = db.prepare(`${sql} LIMIT ? OFFSET ?`).all(...args, pageLimit, pageOffset)
    lookups = loadLabelLookups(db, labelCorpus, rows)
  }

  const items = rows.map((row) => {
    const info = sourceLabelForWork(row, corpusId, lookups)
    return {
      id: row.id,
      work_id: row.id,
      title: row.title,
      authors: row.authors,
      year: row.year,
      added_at: row.added_at,
      source: row.source,
      origin: pyOr(row.origin_key, row.source_pdf, row.metadata_source, row.source),
      publisher: row.publisher,
      type: row.type,
      source_label: info.source_label,
      source_type: info.source_type,
      source_key: info.source_key,
      status: row.status,
      metadata_status: row.metadata_status,
      download_status: row.download_status,
      doi: row.doi,
      openalex_id: row.openalex_id,
      file_path: row.file_path
    }
  })

  const totals = stageTotals(statusCounts)
  return { items, total, stage_total: stageKey ? totals[stageKey] : total, stage_totals: totals, status_counts: statusCounts }
}
