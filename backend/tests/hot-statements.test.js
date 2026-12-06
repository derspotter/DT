import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import Database from 'better-sqlite3'
import bcrypt from 'bcryptjs'
import request from 'supertest'
import { jest } from '@jest/globals'
import { cachedStatementCount } from '../src/dbHelpers.js'

// D4 (BE-35): the per-request auth statements, the memo stamp and the fixed
// statements of the live-refresh routes are prepared once per connection;
// request-shaped SQL (jobs-summary's IN lists) is not cached, and membership is
// still read on every request.
describe('hot-path statements', () => {
  let app
  let dbPath = ''
  let tmpDir = ''
  let adminToken = ''
  let memberToken = ''
  const adminUsername = 'hot-admin'
  const adminPassword = 'hot-admin-password'
  const fx = {}

  const GET_USER_SQL = 'SELECT id, username, email, account_status, last_corpus_id FROM users WHERE id = ?'

  const withDb = (fn) => {
    const db = new Database(dbPath)
    try {
      return fn(db)
    } finally {
      db.close()
    }
  }

  const login = async (username, password) => {
    const res = await request(app).post('/api/auth/login').send({ username, password })
    expect(res.status).toBe(200)
    return res.body.token
  }

  const insertWork = (db, corpusId, title, metadataStatus) => {
    const workId = Number(
      db
        .prepare(
          `INSERT INTO works (title, normalized_title, authors, year, metadata_status, download_status)
           VALUES (?, ?, 'Hot Author', 2026, ?, 'not_requested')`
        )
        .run(title, title.toLowerCase(), metadataStatus).lastInsertRowid
    )
    db.prepare('INSERT INTO corpus_works (corpus_id, work_id) VALUES (?, ?)').run(corpusId, workId)
    return workId
  }

  beforeAll(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dt-hot-statements-'))
    dbPath = path.join(tmpDir, 'hot.db')
    process.env.RAG_FEEDER_DB_PATH = dbPath
    process.env.RAG_FEEDER_JWT_SECRET = 'hot-secret'
    process.env.RAG_ADMIN_USER = adminUsername
    process.env.RAG_ADMIN_PASSWORD = adminPassword

    const { createApp } = await import('../src/app.js')
    app = createApp({ broadcast: () => {} })
    adminToken = await login(adminUsername, adminPassword)

    withDb((db) => {
      const adminId = Number(db.prepare('SELECT id FROM users WHERE username = ?').get(adminUsername).id)
      fx.adminCorpus = Number(
        db.prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)').run('Admin corpus', adminId).lastInsertRowid
      )
      db.prepare("INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, 'owner')").run(adminId, fx.adminCorpus)
      db.prepare('UPDATE users SET last_corpus_id = ? WHERE id = ?').run(fx.adminCorpus, adminId)
      insertWork(db, fx.adminCorpus, 'Hot pending one', 'pending')
      insertWork(db, fx.adminCorpus, 'Hot matched one', 'matched')

      fx.memberId = Number(
        db
          .prepare(
            `INSERT INTO users (username, password_hash, email, account_status, password_set_at)
             VALUES ('hot-member', ?, 'hot-member@example.test', 'active', CURRENT_TIMESTAMP)`
          )
          .run(bcrypt.hashSync('hot-member-password', 10)).lastInsertRowid
      )
      fx.memberCorpus = Number(
        db.prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)').run('Member corpus', fx.memberId).lastInsertRowid
      )
      db.prepare("INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, 'owner')").run(fx.memberId, fx.memberCorpus)
      db.prepare('UPDATE users SET last_corpus_id = ? WHERE id = ?').run(fx.memberCorpus, fx.memberId)

      for (let i = 1; i <= 3; i += 1) {
        db.prepare("INSERT INTO pipeline_jobs (corpus_id, job_type, status, parameters_json) VALUES (?, 'enrich', 'completed', '{}')")
          .run(fx.adminCorpus)
      }
    })
    memberToken = await login('hot-member', 'hot-member-password')
  }, 30_000)

  afterAll(() => {
    delete process.env.RAG_FEEDER_DB_PATH
    delete process.env.RAG_FEEDER_JWT_SECRET
    delete process.env.RAG_ADMIN_USER
    delete process.env.RAG_ADMIN_PASSWORD
    if (tmpDir && fs.existsSync(tmpDir)) {
      fs.rmSync(tmpDir, { recursive: true, force: true })
    }
  })

  afterEach(() => {
    jest.restoreAllMocks()
  })

  const asAdmin = (url) => request(app).get(url).set('Authorization', `Bearer ${adminToken}`)

  test('two /api/auth/me requests prepare the getUserById SQL at most once', async () => {
    const prepare = jest.spyOn(Database.prototype, 'prepare')
    const first = await asAdmin('/api/auth/me')
    const second = await asAdmin('/api/auth/me')
    expect([first.status, second.status]).toEqual([200, 200])
    expect(second.body.user.last_corpus_id).toBe(fx.adminCorpus)
    const userPrepares = prepare.mock.calls.filter(([sql]) => sql === GET_USER_SQL)
    expect(userPrepares.length).toBeLessThanOrEqual(1)
  })

  test('a second worker-status poll prepares nothing and still recomputes the backlog', async () => {
    const prepare = jest.spyOn(Database.prototype, 'prepare')
    const first = await asAdmin('/api/pipeline/worker/status')
    expect(first.status).toBe(200)
    expect(first.body.backlog).toMatchObject({ corpus_id: fx.adminCorpus, raw_pending: 1, matched: 1 })

    // A commit by another connection invalidates the backlog memo (data_version).
    withDb((db) => insertWork(db, fx.adminCorpus, 'Hot pending two', 'pending'))
    prepare.mockClear()
    const second = await asAdmin('/api/pipeline/worker/status')
    expect(second.status).toBe(200)
    expect(second.body.backlog).toMatchObject({ corpus_id: fx.adminCorpus, raw_pending: 2, matched: 1 })
    expect(prepare.mock.calls.map(([sql]) => sql)).toEqual([])
  })

  test('removing the caller\'s membership between requests gives the no-access answer', async () => {
    const before = await request(app).get('/api/downloads').set('Authorization', `Bearer ${memberToken}`)
    expect(before.status).toBe(200)
    withDb((db) =>
      db.prepare('DELETE FROM user_corpora WHERE user_id = ? AND corpus_id = ?').run(fx.memberId, fx.memberCorpus)
    )
    const after = await request(app).get('/api/downloads').set('Authorization', `Bearer ${memberToken}`)
    expect(after.status).toBe(403)
    expect(after.body).toEqual({ error: 'Select a corpus first' })
  })

  test('jobs-summary\'s request-shaped statement is prepared again for a repeated shape', async () => {
    const prepare = jest.spyOn(Database.prototype, 'prepare')
    const jobsSql = () => prepare.mock.calls.map(([sql]) => sql).filter((sql) => sql.includes('FROM pipeline_jobs') && sql.includes('LIMIT ?'))
    const shapes = ['job_ids=1,2&types=enrich', 'job_ids=1,2,3', 'types=enrich,download', 'job_ids=1,2&types=enrich']
    for (const query of shapes) {
      const res = await asAdmin(`/api/pipeline/jobs/summary?${query}`)
      expect(res.status).toBe(200)
    }
    const prepared = jobsSql()
    expect(prepared).toHaveLength(shapes.length)
    expect(new Set(prepared).size).toBe(3)
    expect(prepared[3]).toBe(prepared[0])
  })

  test('jobs-summary polls with varying shapes leave the statement cache size unchanged', async () => {
    const poll = async (query) => {
      const res = await asAdmin(`/api/pipeline/jobs/summary?${query}`)
      expect(res.status).toBe(200)
    }
    await poll('job_ids=1')
    const afterOne = cachedStatementCount(app.authDb)
    expect(afterOne).toBeGreaterThan(0)
    const types = ['enrich', 'download', 'pipeline_tick', 'scrape_eurlex', 'scrape_expert_groups']
    for (let i = 2; i <= 21; i += 1) {
      const ids = Array.from({ length: i }, (_, k) => k + 1).join(',')
      await poll(`job_ids=${ids}&types=${types.slice(0, (i % types.length) + 1).join(',')}`)
    }
    expect(cachedStatementCount(app.authDb)).toBe(afterOne)
  })
})
