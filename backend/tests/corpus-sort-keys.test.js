// work_sort_keys (spec D1/D2): precomputed corpus sort and search keys, kept
// stale by plain-SQL triggers and filled by a background refresh. The listing
// reads them with the JS functions as fallback and never writes.
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { execFileSync } from 'node:child_process'
import { jest } from '@jest/globals'
import Database from 'better-sqlite3'
import {
  listCorpus,
  ensureWorkSortKeys,
  refreshWorkSortKeys,
  startWorkSortKeyRefresh,
} from '../src/corpusList.js'

const PY = process.env.RAG_FEEDER_PYTHON || '/home/jay/DT/venv/bin/python'
function pythonRuns(exe) {
  try {
    execFileSync(exe, ['-c', 'import sqlite3'], { stdio: 'ignore' })
    return true
  } catch {
    return false
  }
}
const HAS_PY = pythonRuns(PY)
const pyTest = HAS_PY ? test : test.skip

const SCHEMA = `
CREATE TABLE works (
  id INTEGER PRIMARY KEY, title TEXT, authors TEXT, year INTEGER, doi TEXT, openalex_id TEXT,
  source TEXT, publisher TEXT, type TEXT, metadata_status TEXT, metadata_source TEXT,
  download_status TEXT, file_path TEXT, origin_type TEXT, origin_key TEXT, source_pdf TEXT,
  run_id INTEGER, created_at TIMESTAMP
);
CREATE TABLE corpus_works (corpus_id INTEGER NOT NULL, work_id INTEGER NOT NULL, added_at TIMESTAMP, PRIMARY KEY (corpus_id, work_id));
CREATE TABLE search_runs (id INTEGER PRIMARY KEY, query TEXT);
CREATE TABLE ingest_source_metadata (corpus_id INTEGER, ingest_source TEXT, title TEXT, authors TEXT, source_pdf TEXT, PRIMARY KEY (corpus_id, ingest_source));
CREATE TABLE seed_candidates_in_corpus (corpus_id INTEGER, work_id INTEGER, source_type TEXT, source_key TEXT, marked_at TEXT);
CREATE INDEX idx_works_year_id ON works(year, id);
CREATE INDEX idx_corpus_works_added ON corpus_works(corpus_id, added_at, work_id);
`
const STATUSES = ['matched', 'pending', 'failed', 'in_progress', 'Matched ']

let tempDir
beforeAll(() => {
  tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dt-corpus-sort-keys-'))
})
afterAll(() => {
  if (tempDir) fs.rmSync(tempDir, { recursive: true, force: true })
})

let fileSeq = 0
// A WAL database with `n` works, all in corpus 1, integer years >= 1950.
function buildDb(n = 1000, { keys = true, refresh = true, wal = true } = {}) {
  fileSeq += 1
  const file = path.join(tempDir, `keys-${fileSeq}.db`)
  const db = new Database(file)
  if (wal) db.pragma('journal_mode = WAL')
  db.exec(SCHEMA)
  const work = db.prepare(`INSERT INTO works (id, title, authors, year, source, metadata_status, download_status, created_at)
    VALUES (?, ?, ?, ?, ?, ?, 'not_requested', '2025-01-01')`)
  const member = db.prepare('INSERT INTO corpus_works (corpus_id, work_id, added_at) VALUES (1, ?, ?)')
  db.transaction(() => {
    for (let i = 1; i <= n; i += 1) {
      work.run(i, `Work ${i} on labour`, JSON.stringify([`Author ${i % 37}`]), 1950 + (i % 70), `Venue ${i % 11}`, STATUSES[i % STATUSES.length])
      member.run(i, `2026-01-${String((i % 28) + 1).padStart(2, '0')} 00:00:00`)
    }
  })()
  if (keys) ensureWorkSortKeys(db)
  if (keys && refresh) while (refreshWorkSortKeys(db).remaining);
  return { db, file }
}

const staleCount = (db) => db.prepare('SELECT COUNT(*) AS n FROM work_sort_keys WHERE search_text IS NULL').get().n

// Re-registers the three key functions with counting wrappers (the test data
// is plain text, so these simple bodies give the same values). listCorpus
// registers its own only once per connection, so these stay in place.
function countKeyFunctions(db) {
  listCorpus(db, { corpusId: 1, limit: 1 })
  const calls = { dt_corpus_search_text: [], dt_corpus_lower: 0, dt_corpus_authors_key: 0 }
  const str = (v) => (v === null || v === undefined || v === '' ? '' : String(v))
  db.function('dt_corpus_search_text', { deterministic: true }, (title, authors, source) => {
    calls.dt_corpus_search_text.push(title)
    return [title, authors, source].filter((v) => str(v)).map(String).join(' ').toLowerCase()
  })
  db.function('dt_corpus_lower', { deterministic: true }, (value) => {
    calls.dt_corpus_lower += 1
    return str(value).toLowerCase()
  })
  db.function('dt_corpus_authors_key', { deterministic: true }, (value) => {
    calls.dt_corpus_authors_key += 1
    const parsed = JSON.parse(value)
    return String(parsed[0]).trim().toLowerCase()
  })
  return {
    calls,
    total: () => calls.dt_corpus_search_text.length + calls.dt_corpus_lower + calls.dt_corpus_authors_key,
    reset: () => {
      calls.dt_corpus_search_text.length = 0
      calls.dt_corpus_lower = 0
      calls.dt_corpus_authors_key = 0
    },
  }
}

describe('with fresh keys', () => {
  let db
  beforeAll(() => {
    ;({ db } = buildDb())
  })
  afterAll(() => db?.close())

  test('ensureWorkSortKeys creates the table, the stale index and the three triggers', () => {
    const names = db.prepare("SELECT type, name FROM sqlite_master WHERE name LIKE '%work_sort_keys%'").all()
      .map((row) => `${row.type}:${row.name}`).sort()
    expect(names).toEqual([
      'index:idx_work_sort_keys_stale',
      'table:work_sort_keys',
      'trigger:trg_work_sort_keys_ad',
      'trigger:trg_work_sort_keys_ai',
      'trigger:trg_work_sort_keys_au',
    ])
    expect(db.prepare('SELECT COUNT(*) AS n FROM work_sort_keys').get().n).toBe(1000)
    expect(staleCount(db)).toBe(0)
  })

  test('q, title, authors and source listings call no key function', () => {
    const counter = countKeyFunctions(db)
    for (const options of [{ q: 'labour' }, { sort: 'title:asc' }, { sort: 'authors:desc' }, { sort: 'source:asc' }, { q: 'work 1', sort: 'title:desc' }]) {
      counter.reset()
      const result = listCorpus(db, { corpusId: 1, limit: 50, ...options })
      expect(result.items.length).toBeGreaterThan(0)
      expect([options, counter.total()]).toEqual([options, 0])
    }
    counter.reset()
    expect(listCorpus(db, { corpusId: 1, q: 'labour' }).total).toBe(1000)
    expect(listCorpus(db, { corpusId: 1, sort: 'title:asc', limit: 2 }).items.map((i) => i.title))
      .toEqual(['Work 1 on labour', 'Work 10 on labour'])
    expect(counter.total()).toBe(0)
  })

  test('a metadata sort over ASCII statuses calls dt_corpus_lower 0 times', () => {
    const counter = countKeyFunctions(db)
    const result = listCorpus(db, { corpusId: 1, sort: 'metadata:asc', limit: 5 })
    expect(counter.calls.dt_corpus_lower).toBe(0)
    expect(result.items[0].metadata_status).toBe('failed')
    listCorpus(db, { corpusId: 1, sort: 'download:desc', limit: 5 })
    expect(counter.calls.dt_corpus_lower).toBe(0)
  })

  test('query plans with q keep idx_works_year_id and idx_corpus_works_added', () => {
    const captured = {}
    const original = db.prepare.bind(db)
    db.prepare = (sql) => {
      const stmt = original(sql)
      if (sql.includes('w.file_path')) {
        const all = stmt.all.bind(stmt)
        stmt.all = (...args) => {
          Object.assign(captured, { sql, args })
          return all(...args)
        }
      }
      return stmt
    }
    const plan = () => original(`EXPLAIN QUERY PLAN ${captured.sql}`).all(...captured.args).map((row) => row.detail).join('\n')
    try {
      listCorpus(db, { corpusId: 1, q: 'labour', smallCorpusLimit: 0 })
      expect(captured.sql).toContain('work_sort_keys')
      expect(captured.sql).toContain('WHERE EXISTS')
      expect(plan()).toContain('idx_works_year_id')
      expect(plan()).not.toContain('USE TEMP B-TREE FOR ORDER BY')

      listCorpus(db, { corpusId: 1, q: 'labour', sort: 'added:desc' })
      expect(captured.sql).toContain('work_sort_keys')
      expect(plan()).toContain('idx_corpus_works_added')
      expect(plan()).not.toContain('USE TEMP B-TREE FOR ORDER BY')
    } finally {
      delete db.prepare
    }
  })
})

test('a listing runs no INSERT, UPDATE or DELETE, even with stale keys', () => {
  const { db } = buildDb(200, { refresh: false })
  const Statement = Object.getPrototypeOf(db.prepare('SELECT 1'))
  const originalRun = Statement.run
  const prepared = []
  const runs = []
  const originalPrepare = db.prepare.bind(db)
  db.prepare = (sql) => {
    prepared.push(sql)
    return originalPrepare(sql)
  }
  Statement.run = function (...args) {
    runs.push(this.source)
    return originalRun.apply(this, args)
  }
  const changesBefore = db.prepare('SELECT total_changes() AS n').get().n
  try {
    for (const options of [{}, { q: 'labour' }, { sort: 'title:asc' }, { sort: 'seed:asc' }, { sort: 'added:asc', q: 'work' }]) {
      listCorpus(db, { corpusId: 1, ...options })
      listCorpus(db, { corpusId: null, ...options })
    }
    expect(prepared.filter((sql) => /^\s*(INSERT|UPDATE|DELETE|REPLACE)\b/i.test(sql))).toEqual([])
    // Only the read transactions' own BEGIN/COMMIT run.
    expect(runs.length).toBeGreaterThan(0)
    expect(runs.filter((sql) => !/^(BEGIN|COMMIT)\b/i.test(sql))).toEqual([])
    expect(db.prepare('SELECT total_changes() AS n').get().n).toBe(changesBefore)
    expect(staleCount(db)).toBe(200)
  } finally {
    Statement.run = originalRun
    delete db.prepare
    db.close()
  }
})

pyTest('a Python sqlite3 title update is found through the fallback, then through the key after one refresh', () => {
  const { db, file } = buildDb()
  try {
    execFileSync(PY, ['-c', [
      'import sqlite3, sys',
      'conn = sqlite3.connect(sys.argv[1])',
      "conn.execute(\"UPDATE works SET title = 'Zürich Studies' WHERE id = 500\")",
      'conn.commit()',
      'conn.close()',
    ].join('\n'), file])
    expect(staleCount(db)).toBe(1)

    const counter = countKeyFunctions(db)
    const perStatement = []
    const original = db.prepare.bind(db)
    db.prepare = (sql) => {
      const stmt = original(sql)
      const all = stmt.all.bind(stmt)
      stmt.all = (...args) => {
        const before = counter.calls.dt_corpus_search_text.length
        const rows = all(...args)
        const ran = counter.calls.dt_corpus_search_text.slice(before)
        if (ran.length) perStatement.push({ grouped: /GROUP BY/.test(sql), ran })
        return rows
      }
      return stmt
    }
    try {
      const result = listCorpus(db, { corpusId: 1, q: 'zürich' })
      expect(result.total).toBe(1)
      expect(result.items.map((i) => i.id)).toEqual([500])
      // Once in the grouped count, once in the page statement, each for the stale row only.
      expect(perStatement).toEqual([
        { grouped: true, ran: ['Zürich Studies'] },
        { grouped: false, ran: ['Zürich Studies'] },
      ])

      expect(refreshWorkSortKeys(db)).toEqual({ updated: 1, busy: false, remaining: false })
      counter.reset()
      perStatement.length = 0
      expect(listCorpus(db, { corpusId: 1, q: 'zürich' }).items.map((i) => i.id)).toEqual([500])
      expect(counter.total()).toBe(0)
    } finally {
      delete db.prepare
    }
  } finally {
    db.close()
  }
})

test('triggers leave a changed work stale, also under OR IGNORE, and follow id changes and deletes', () => {
  const { db } = buildDb(20)
  try {
    const key = (id) => db.prepare('SELECT * FROM work_sort_keys WHERE work_id = ?').get(id)
    expect(key(1).search_text).not.toBeNull()

    db.prepare("UPDATE OR IGNORE works SET title = 'Changed' WHERE id = 1").run()
    expect(key(1)).toEqual({ work_id: 1, title_key: null, authors_key: null, source_key: null, search_text: null })

    // An orphan key row with an old value: the insert must replace it with a stale one.
    db.prepare("INSERT INTO work_sort_keys VALUES (5000, 'old', 'old', 'old', 'old')").run()
    db.prepare("INSERT OR IGNORE INTO works (id, title) VALUES (5000, 'New')").run()
    expect(key(5000).search_text).toBeNull()

    // Updating an unrelated column leaves a fresh key alone.
    db.prepare("UPDATE works SET metadata_status = 'failed' WHERE id = 2").run()
    expect(key(2).search_text).not.toBeNull()

    db.prepare('UPDATE works SET id = 6000 WHERE id = 3').run()
    expect(key(3)).toBeUndefined()
    expect(key(6000).search_text).toBeNull()

    db.prepare('DELETE FROM works WHERE id = 4').run()
    expect(key(4)).toBeUndefined()

    while (refreshWorkSortKeys(db).remaining);
    expect(key(1).search_text).toBe('changed ["author 1"] venue 1')
    expect(key(5000)).toMatchObject({ title_key: 'new', authors_key: '', source_key: '', search_text: 'new' })
  } finally {
    db.close()
  }
})

test('a refresh computes at most 1,000 stale rows per call', () => {
  const { db } = buildDb(2500, { refresh: false })
  try {
    expect(staleCount(db)).toBe(2500)
    expect(refreshWorkSortKeys(db)).toEqual({ updated: 1000, busy: false, remaining: true })
    expect(refreshWorkSortKeys(db)).toEqual({ updated: 1000, busy: false, remaining: true })
    expect(refreshWorkSortKeys(db)).toEqual({ updated: 500, busy: false, remaining: false })
    expect(staleCount(db)).toBe(0)
    expect(refreshWorkSortKeys(db)).toEqual({ updated: 0, busy: false, remaining: false })
  } finally {
    db.close()
  }
})

test('the refresh limit is clamped to 1..1000; a non-finite or < 1 limit means 1000', () => {
  const { db } = buildDb(9000, { refresh: false })
  try {
    expect(refreshWorkSortKeys(db, { limit: 10 }).updated).toBe(10)
    expect(refreshWorkSortKeys(db, { limit: 5000 }).updated).toBe(1000)
    for (const limit of [-1, 0, 0.5, Number.NaN, Number.POSITIVE_INFINITY, 'abc', null]) {
      expect([limit, refreshWorkSortKeys(db, { limit }).updated]).toEqual([limit, 1000])
    }
  } finally {
    db.close()
  }
})

test('a refresh against a held write lock returns busy at once, writes nothing and restores busy_timeout', () => {
  const { db, file } = buildDb(50, { refresh: false })
  const other = new Database(file)
  // db.transaction runs its BEGIN through Statement#run: record the
  // busy_timeout in force at the moment the batch attempts BEGIN IMMEDIATE.
  const Statement = Object.getPrototypeOf(db.prepare('SELECT 1'))
  const originalRun = Statement.run
  const begins = []
  Statement.run = function (...args) {
    if (/^BEGIN IMMEDIATE/i.test(this.source)) begins.push(this.database.pragma('busy_timeout', { simple: true }))
    return originalRun.apply(this, args)
  }
  try {
    db.pragma('busy_timeout = 15000')
    other.exec('BEGIN IMMEDIATE')
    expect(refreshWorkSortKeys(db)).toEqual({ updated: 0, busy: true, remaining: true })
    expect(begins).toEqual([0])
    expect(db.pragma('busy_timeout', { simple: true })).toBe(15000)
    other.exec('ROLLBACK')
    expect(staleCount(db)).toBe(50)
  } finally {
    Statement.run = originalRun
    other.close()
    db.close()
  }
})

describe('startWorkSortKeyRefresh', () => {
  afterEach(() => {
    jest.useRealTimers()
  })

  test('chains batches with setImmediate until no stale row remains, then polls', () => {
    const { db } = buildDb(2500, { refresh: false })
    jest.useFakeTimers()
    const job = startWorkSortKeyRefresh(db)
    try {
      // Startup waits for the delayed poll.
      jest.advanceTimersByTime(4999)
      expect(staleCount(db)).toBe(2500)
      jest.advanceTimersByTime(1)
      expect(staleCount(db)).toBe(1500)
      const started = Date.now()
      // One batch per immediate, with no poll delay between them
      // (runOnlyPendingTimers runs the one immediate the last batch queued).
      jest.runOnlyPendingTimers()
      expect(staleCount(db)).toBe(500)
      jest.runOnlyPendingTimers()
      expect(staleCount(db)).toBe(0)
      expect(Date.now() - started).toBeLessThan(5000)
      // New stale rows wait for the next poll.
      db.prepare("UPDATE works SET title = 'Again' WHERE id = 7").run()
      jest.advanceTimersByTime(4999)
      expect(staleCount(db)).toBe(1)
      jest.advanceTimersByTime(1)
      expect(staleCount(db)).toBe(0)
    } finally {
      job.stop()
      db.close()
    }
  })

  test('after SQLITE_BUSY it waits for the 5 s poll instead of retrying at once', () => {
    const { db, file } = buildDb(2500, { refresh: false })
    const other = new Database(file)
    jest.useFakeTimers()
    const job = startWorkSortKeyRefresh(db)
    try {
      other.exec('BEGIN IMMEDIATE')
      jest.advanceTimersByTime(5000)
      other.exec('ROLLBACK')
      expect(staleCount(db)).toBe(2500)
      jest.advanceTimersByTime(4999)
      expect(staleCount(db)).toBe(2500)
      jest.advanceTimersByTime(1)
      expect(staleCount(db)).toBe(1500)
      jest.runOnlyPendingTimers()
      jest.runOnlyPendingTimers()
      expect(staleCount(db)).toBe(0)
    } finally {
      job.stop()
      other.close()
      db.close()
    }
  })

  test('the delayed probe never waits on a lock: busy counts as busy and reuses the poll', () => {
    // Rollback-journal mode: an exclusive lock blocks readers too.
    const { db, file } = buildDb(50, { refresh: false, wal: false })
    const other = new Database(file)
    db.pragma('busy_timeout = 15000')
    // busy_timeout in force whenever the job runs a statement. Execution, not
    // prepare, is watched: tableExists' statement is cached per connection.
    const seen = []
    const proto = Object.getPrototypeOf(db.prepare('SELECT 1'))
    const originals = { get: proto.get, all: proto.all, run: proto.run }
    let reading = false
    for (const method of Object.keys(originals)) {
      proto[method] = function (...args) {
        if (this.database === db && !reading && !/^PRAGMA/i.test(this.source)) {
          reading = true
          try {
            seen.push({ sql: this.source, timeout: db.pragma('busy_timeout', { simple: true }) })
          } finally {
            reading = false
          }
        }
        return originals[method].apply(this, args)
      }
    }
    jest.useFakeTimers()
    const job = startWorkSortKeyRefresh(db)
    try {
      other.exec('BEGIN EXCLUSIVE')
      jest.advanceTimersByTime(5000)
      expect(seen.length).toBeGreaterThan(0)
      expect(seen.every((entry) => entry.timeout === 0)).toBe(true)
      expect(db.pragma('busy_timeout', { simple: true })).toBe(15000)
      other.exec('ROLLBACK')
      expect(staleCount(db)).toBe(50)
      // No hot retry: the next attempt is the next poll.
      jest.advanceTimersByTime(4999)
      expect(staleCount(db)).toBe(50)
      jest.advanceTimersByTime(1)
      expect(staleCount(db)).toBe(0)
      expect(db.pragma('busy_timeout', { simple: true })).toBe(15000)
    } finally {
      job.stop()
      Object.assign(proto, originals)
      other.close()
      db.close()
    }
  })

  test('64-bit work ids keep their own key, and the job goes idle (BE-03)', () => {
    const { db } = buildDb(0, { refresh: false })
    const big = [9007199254740992n, 9007199254740993n]
    const insert = db.prepare('INSERT INTO works (id, title, authors, source) VALUES (?, ?, ?, ?)')
    insert.run(big[0], 'Even Title', JSON.stringify(['Even Author']), 'Even Venue')
    insert.run(big[1], 'Odd Title', JSON.stringify(['Odd Author']), 'Odd Venue')
    jest.useFakeTimers()
    const immediates = jest.spyOn(global, 'setImmediate')
    const job = startWorkSortKeyRefresh(db)
    try {
      jest.advanceTimersByTime(5000)
      jest.runOnlyPendingTimers()
      const keys = db.prepare('SELECT work_id, title_key, authors_key, source_key, search_text FROM work_sort_keys ORDER BY work_id')
        .safeIntegers(true).all()
      expect(keys).toEqual([
        { work_id: big[0], title_key: 'even title', authors_key: 'even author', source_key: 'even venue', search_text: 'even title ["even author"] even venue' },
        { work_id: big[1], title_key: 'odd title', authors_key: 'odd author', source_key: 'odd venue', search_text: 'odd title ["odd author"] odd venue' },
      ])
      // Idle: no batch was chained, and later polls find nothing to do.
      expect(immediates).not.toHaveBeenCalled()
      jest.advanceTimersByTime(60_000)
      expect(immediates).not.toHaveBeenCalled()
      expect(jest.getTimerCount()).toBe(1)
    } finally {
      job.stop()
      immediates.mockRestore()
      db.close()
    }
  })

  test('a batch that wrote no row is not chained on setImmediate, even with stale rows left (BE-03)', () => {
    const { db } = buildDb(3, { refresh: false })
    // Every write to the key of work 2 is silently ignored: it stays stale.
    db.exec(`CREATE TRIGGER test_freeze_key BEFORE UPDATE ON work_sort_keys WHEN OLD.work_id = 2
      BEGIN SELECT RAISE(IGNORE); END`)
    jest.useFakeTimers()
    const immediates = jest.spyOn(global, 'setImmediate')
    const job = startWorkSortKeyRefresh(db)
    try {
      // The first batch writes works 1 and 3, so the next one is chained.
      jest.advanceTimersByTime(5000)
      expect(staleCount(db)).toBe(1)
      expect(immediates).toHaveBeenCalledTimes(1)
      // The chained batch writes nothing: back to the delayed poll, no hot loop.
      jest.runOnlyPendingTimers()
      expect(refreshWorkSortKeys(db)).toEqual({ updated: 0, busy: false, remaining: true })
      jest.advanceTimersByTime(60_000)
      expect(immediates).toHaveBeenCalledTimes(1)
      expect(jest.getTimerCount()).toBe(1)
    } finally {
      job.stop()
      immediates.mockRestore()
      db.close()
    }
  })

  test('a non-busy error logs code and stack once, then backs off 5 s doubling up to 10 min, and resets on success (SFH 6)', () => {
    const { db } = buildDb(5, { refresh: false })
    const errors = jest.spyOn(console, 'error').mockImplementation(() => {})
    // Each batch opens with BEGIN IMMEDIATE: record it, and fail it while `failing`.
    let failing = true
    const attempts = []
    const proto = Object.getPrototypeOf(db.prepare('SELECT 1'))
    const originalRun = proto.run
    proto.run = function (...args) {
      if (this.database === db && /^BEGIN IMMEDIATE/i.test(this.source)) {
        attempts.push(Date.now())
        if (failing) {
          const error = new Error('attempt to write a readonly database')
          error.code = 'SQLITE_READONLY'
          throw error
        }
      }
      return originalRun.apply(this, args)
    }
    jest.useFakeTimers()
    const start = Date.now()
    const job = startWorkSortKeyRefresh(db)
    const since = () => attempts.map((t) => t - start)
    try {
      // Attempts at 5 s, then +5, +10, +20 ... doubling, capped at 600 s.
      jest.advanceTimersByTime(1_840_000)
      expect(since()).toEqual([5000, 10_000, 20_000, 40_000, 80_000, 160_000, 320_000, 640_000, 1_240_000, 1_840_000])
      expect(errors).toHaveBeenCalledTimes(10)
      const first = errors.mock.calls[0].join(' ')
      expect(first).toContain('SQLITE_READONLY')
      expect(first).toMatch(/\n\s+at /)
      errors.mock.calls.slice(1).forEach((call, i) => {
        const line = call.join(' ')
        expect(line).toContain('SQLITE_READONLY')
        expect(line).toContain(`repeat ${i + 2}`)
        expect(line).not.toMatch(/\n\s+at /)
      })
      // The next attempt succeeds: keys filled, backoff and log state reset.
      failing = false
      jest.advanceTimersByTime(600_000)
      expect(staleCount(db)).toBe(0)
      failing = true
      attempts.length = 0
      errors.mockClear()
      db.prepare("UPDATE works SET title = 'Again' WHERE id = 3").run()
      const resumed = Date.now()
      jest.advanceTimersByTime(15_000)
      expect(attempts.map((t) => t - resumed)).toEqual([5000, 10_000])
      expect(errors.mock.calls[0].join(' ')).toMatch(/\n\s+at /)
      expect(errors.mock.calls[1].join(' ')).toContain('repeat 2')
    } finally {
      job.stop()
      proto.run = originalRun
      errors.mockRestore()
      db.close()
    }
  })

  test('a busy batch between failures does not reset the backoff (final re-review)', () => {
    const { db } = buildDb(5, { refresh: false })
    const errors = jest.spyOn(console, 'error').mockImplementation(() => {})
    const codes = ['SQLITE_READONLY', 'SQLITE_READONLY', 'SQLITE_BUSY', 'SQLITE_READONLY']
    const proto = Object.getPrototypeOf(db.prepare('SELECT 1'))
    const originalRun = proto.run
    proto.run = function (...args) {
      if (this.database === db && /^BEGIN IMMEDIATE/i.test(this.source) && codes.length) {
        const error = new Error('injected')
        error.code = codes.shift()
        throw error
      }
      return originalRun.apply(this, args)
    }
    jest.useFakeTimers()
    const job = startWorkSortKeyRefresh(db)
    try {
      while (codes.length) jest.runOnlyPendingTimers()
      const lines = errors.mock.calls.map((call) => call.join(' '))
      expect(lines).toHaveLength(3)
      expect(lines[2]).toContain('repeat 3')
      expect(lines[2]).not.toMatch(/\n\s+at /)
    } finally {
      job.stop()
      proto.run = originalRun
      errors.mockRestore()
      db.close()
    }
  })

  test('stop() cancels the pending batch', () => {
    const { db } = buildDb(10, { refresh: false })
    jest.useFakeTimers()
    const job = startWorkSortKeyRefresh(db)
    try {
      job.stop()
      jest.advanceTimersByTime(60_000)
      expect(staleCount(db)).toBe(10)
    } finally {
      db.close()
    }
  })
})
