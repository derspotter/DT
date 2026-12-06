// FE-73, spec D8: extraction attempts. The POST is idempotent per
// (user, attemptId); replies and the status endpoint carry the process's
// boot id; a retry from another process is refused with 412 before any work;
// the attempt map is bounded (cap, replay window) and answers 429 when full of
// live entries. A fake interpreter stands in for Python; pdf_page_count.py
// waits for a per-file gate so a run can be held in `running`.
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { createRequire } from 'node:module'
import Database from 'better-sqlite3'
import bcrypt from 'bcryptjs'
import request from 'supertest'
import { jest } from '@jest/globals'

const require = createRequire(import.meta.url)

const FAKE_PYTHON = `#!/usr/bin/env node
const fs = require('node:fs')
const path = require('node:path')
const env = process.env
const script = path.basename(process.argv[2] || '')
const args = process.argv.slice(3)
fs.appendFileSync(env.FAKE_PY_LOG, JSON.stringify({ script, args }) + '\\n')
const argAfter = (flag) => {
  const i = args.indexOf(flag)
  return i >= 0 ? args[i + 1] : null
}
if (script === 'pdf_page_count.py') {
  // Held until the test creates <FAKE_GATE_DIR>/<pdf basename> (or ALL, at
  // teardown); never longer than 30 s.
  const gate = path.join(env.FAKE_GATE_DIR, path.basename(args[0] || ''))
  const all = path.join(env.FAKE_GATE_DIR, 'ALL')
  const pause = new Int32Array(new SharedArrayBuffer(4))
  const deadline = Date.now() + 30000
  while (!fs.existsSync(gate) && !fs.existsSync(all) && Date.now() < deadline) Atomics.wait(pause, 0, 0, 20)
  console.log('3')
} else if (script === 'llm_upload_pdf.py') {
  console.log(JSON.stringify({ name: 'files/fake-upload' }))
} else if (script === 'llm_delete_upload.py') {
  console.log(JSON.stringify({ deleted: true }))
} else if (script === 'get_bib_pages.py') {
  const input = argAfter('--input-pdf')
  const base = path.basename(input, path.extname(input))
  const out = path.resolve(argAfter('--output-dir'))
  const dir = path.basename(out) === base ? out : path.join(out, base)
  fs.mkdirSync(dir, { recursive: true })
  fs.writeFileSync(path.join(dir, 'page_1.pdf'), '%PDF-1.4\\n%%EOF\\n')
  process.exit(0)
} else if (script === 'APIscraper_v2.py') {
  // Zero yield: no ingest row is written, so every run ends 'failed'.
  console.log('fake APIscraper: no entries')
}
process.exit(0)
`

describe('/api/extract-bibliography attempts (FE-73)', () => {
  let tmpDir = ''
  let dbPath = ''
  let uploadsDir = ''
  let bibDir = ''
  let gateDir = ''
  let logPath = ''
  let createApp
  const clock = { t: 1_000_000 }
  const tokens = {}
  const ids = {}
  const saved = {}
  const silenced = []
  const password = 'attempts-password'
  const PDF = '%PDF-1.4\n%%EOF\n'
  const HOUR = 3_600_000

  const setEnv = (key, value) => {
    if (!(key in saved)) saved[key] = process.env[key]
    if (value === undefined) delete process.env[key]
    else process.env[key] = value
  }
  const withDb = (fn) => {
    const db = new Database(dbPath)
    try {
      return fn(db)
    } finally {
      db.close()
    }
  }
  const waitFor = async (predicate, what) => {
    const deadline = Date.now() + 10_000
    while (!predicate()) {
      if (Date.now() > deadline) throw new Error(`${what} did not happen`)
      await new Promise((resolve) => setTimeout(resolve, 20))
    }
  }
  const pageCountsFor = (filename) => fs.readFileSync(logPath, 'utf8').split('\n').filter(Boolean)
    .map((line) => JSON.parse(line))
    .filter((entry) => entry.script === 'pdf_page_count.py' && entry.args[0].endsWith(filename))

  // One app with its own captured events; `cap` defaults to the production 1000.
  const makeApp = (extractionAttempts = {}) => {
    const events = []
    const app = createApp({
      broadcast: () => {},
      broadcastEvent: (event, target) => events.push({ event, target }),
      extractionAttempts: { now: () => clock.t, ...extractionAttempts },
    })
    const ofAttempt = (attemptId, kind) =>
      events.filter(({ event }) => event.kind === 'extraction' && event.attempt_id === attemptId && (!kind || event.event === kind))
    return { app, events, ofAttempt }
  }

  let counter = 0
  const stage = (owner = 'owner') => {
    counter += 1
    const filename = `00000000-0000-4000-8000-${String(counter).padStart(12, '0')}-paper.pdf`
    fs.writeFileSync(path.join(uploadsDir, filename), PDF)
    withDb((db) => db.prepare('INSERT INTO staged_uploads (filename, user_id) VALUES (?, ?)').run(filename, ids[owner]))
    return { filename, baseName: path.basename(filename, '.pdf') }
  }
  const release = (filename) => fs.writeFileSync(path.join(gateDir, filename), '')
  const post = (app, filename, body, who = 'owner') =>
    request(app)
      .post(`/api/extract-bibliography/${encodeURIComponent(filename)}`)
      .set('Authorization', `Bearer ${tokens[who]}`)
      .send(body)
  const status = (app, attemptId, who = 'owner') =>
    request(app)
      .get(`/api/extract-bibliography/attempts/${encodeURIComponent(attemptId)}`)
      .set('Authorization', `Bearer ${tokens[who]}`)
  let idCounter = 0
  const newId = () => `attempt-${String(++idCounter).padStart(4, '0')}`
  // A checkpoint instead of a fixed wait: runs one more extraction in the
  // corpus and waits for its done event. The queue is FIFO per corpus, so any
  // run a refused request had enqueued there would have started before it.
  const drain = async ({ app, ofAttempt }, corpusId = ids.one, who = 'owner') => {
    const sentinel = stage(who)
    release(sentinel.filename)
    const sentinelId = newId()
    const res = await post(app, sentinel.filename, { corpusId, attemptId: sentinelId }, who)
    expect(res.status).toBe(202)
    await waitFor(() => ofAttempt(sentinelId, 'done').length === 1, 'sentinel done')
    return sentinelId
  }

  beforeAll(async () => {
    for (const method of ['log', 'warn', 'error']) silenced.push(jest.spyOn(console, method).mockImplementation(() => {}))
    tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'dt-extraction-attempts-')))
    dbPath = path.join(tmpDir, 'attempts.db')
    uploadsDir = path.join(tmpDir, 'uploads')
    fs.mkdirSync(uploadsDir)
    gateDir = path.join(tmpDir, 'gates')
    fs.mkdirSync(gateDir)
    bibDir = path.join(tmpDir, 'artifacts', 'bibliographies')
    logPath = path.join(tmpDir, 'fake-python.log')
    const fakePython = path.join(tmpDir, 'fake-python')
    fs.writeFileSync(fakePython, FAKE_PYTHON)
    fs.chmodSync(fakePython, 0o755)
    setEnv('RAG_FEEDER_DB_PATH', dbPath)
    setEnv('RAG_FEEDER_PYTHON', fakePython)
    setEnv('RAG_FEEDER_UPLOADS_DIR', uploadsDir)
    setEnv('RAG_FEEDER_ARTIFACTS_DIR', path.join(tmpDir, 'artifacts'))
    setEnv('FAKE_PY_LOG', logPath)
    setEnv('FAKE_GATE_DIR', gateDir)
    setEnv('RAG_FEEDER_JWT_SECRET', 'attempts-secret')
    setEnv('RAG_ADMIN_USER', 'attempts-admin')
    setEnv('RAG_ADMIN_PASSWORD', 'attempts-admin-password')
    setEnv('RAG_FEEDER_STUB', undefined)

    ;({ createApp } = await import('../src/app.js'))
    const { app } = makeApp()
    withDb((db) => {
      const insertUser = (name) => Number(db.prepare(
        `INSERT INTO users (username, password_hash, email, account_status, password_set_at)
         VALUES (?, ?, ?, 'active', CURRENT_TIMESTAMP)`
      ).run(name, bcrypt.hashSync(password, 4), `${name}@example.test`).lastInsertRowid)
      const insertCorpus = (name, ownerId) => Number(
        db.prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)').run(name, ownerId).lastInsertRowid
      )
      ids.owner = insertUser('attempts-owner')
      ids.other = insertUser('attempts-other')
      ids.one = insertCorpus('One', ids.owner)
      ids.two = insertCorpus('Two', ids.owner)
      ids.three = insertCorpus('Three', ids.owner)
      const member = db.prepare('INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, ?)')
      for (const corpus of [ids.one, ids.two, ids.three]) member.run(ids.owner, corpus, 'owner')
      member.run(ids.other, ids.one, 'editor')
      db.prepare('UPDATE users SET last_corpus_id = ? WHERE id IN (?, ?)').run(ids.one, ids.owner, ids.other)
    })
    for (const who of ['owner', 'other']) {
      const login = await request(app).post('/api/auth/login').send({ username: `attempts-${who}`, password })
      expect(login.status).toBe(200)
      tokens[who] = login.body.token
    }
  })

  afterAll(async () => {
    if (gateDir) fs.writeFileSync(path.join(gateDir, 'ALL'), '')
    // Let held children see the gate and exit before the directory goes.
    await new Promise((resolve) => setTimeout(resolve, 200))
    for (const spy of silenced) spy.mockRestore()
    for (const [key, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[key]
      else process.env[key] = value
    }
    if (tmpDir) fs.rmSync(tmpDir, { recursive: true, force: true })
  })

  test('boot_id is on the POST reply, the status reply and /api/auth/me; attempt_id on the reply and both events', async () => {
    const { app, ofAttempt } = makeApp()
    const { filename } = stage()
    const attemptId = newId()
    release(filename)
    const res = await post(app, filename, { corpusId: ids.one, attemptId })
    expect(res.status).toBe(202)
    const bootId = res.body.boot_id
    expect(res.body).toEqual({ attempt_id: attemptId, state: 'queued', boot_id: bootId })
    expect(typeof bootId).toBe('string')
    expect(bootId.length).toBeGreaterThan(8)
    await waitFor(() => ofAttempt(attemptId, 'done').length === 1, 'done event')
    const started = ofAttempt(attemptId, 'started')
    const done = ofAttempt(attemptId, 'done')
    expect(started).toHaveLength(1)
    for (const { event, target } of [...started, ...done]) {
      expect(event.attempt_id).toBe(attemptId)
      expect(event).not.toHaveProperty('user_id')
      expect(target).toEqual({ userId: ids.owner })
    }
    expect((await status(app, attemptId)).body).toEqual({ state: 'failed', boot_id: bootId })
    const me = await request(app).get('/api/auth/me').set('Authorization', `Bearer ${tokens.owner}`)
    expect(me.body.boot_id).toBe(bootId)
    // Another process has another boot id.
    const other = makeApp()
    const otherMe = await request(other.app).get('/api/auth/me').set('Authorization', `Bearer ${tokens.owner}`)
    expect(otherMe.body.boot_id).not.toBe(bootId)
  }, 15_000)

  test('an invalid, null or non-string attemptId answers 400 and starts nothing', async () => {
    const harness = makeApp()
    const { app, events } = harness
    const { filename } = stage()
    release(filename)
    const bootId = (await request(app).get('/api/auth/me').set('Authorization', `Bearer ${tokens.owner}`)).body.boot_id
    for (const attemptId of ['short', 'has space here', 'x'.repeat(65), null, 12345678, ['attempt-array-1'], { id: 'attempt-obj-1' }]) {
      const res = await post(app, filename, { corpusId: ids.one, attemptId })
      expect([res.status, res.body]).toEqual([400, { error: 'Invalid attemptId', boot_id: bootId }])
    }
    // Every reply of this POST carries the boot id, the corpus middleware's included.
    const badCorpus = await post(app, filename, { corpusId: 'not-a-corpus', attemptId: newId() })
    expect([badCorpus.status, badCorpus.body]).toEqual([400, { error: 'Invalid corpusId', boot_id: bootId }])
    const sentinelId = await drain(harness)
    expect(events.every(({ event }) => event.attempt_id === sentinelId)).toBe(true)
    expect(pageCountsFor(filename)).toEqual([])
  })

  test('the same id, corpus and file replays the current state with one run; another file answers 409', async () => {
    const harness = makeApp()
    const { app, ofAttempt } = harness
    const blocker = stage()
    const target = stage()
    const other = stage()
    const blockerId = newId()
    const attemptId = newId()
    expect((await post(app, blocker.filename, { corpusId: ids.one, attemptId: blockerId })).status).toBe(202)
    await waitFor(() => ofAttempt(blockerId, 'started').length === 1, 'blocker started')

    const first = await post(app, target.filename, { corpusId: ids.one, attemptId })
    expect([first.status, first.body.state]).toEqual([202, 'queued'])
    const bootId = first.body.boot_id
    const replay = (body = {}) => post(app, target.filename, { corpusId: ids.one, attemptId, ...body })
    expect((await replay()).body).toEqual({ attempt_id: attemptId, state: 'queued', boot_id: bootId })
    expect((await replay({ expectedBootId: bootId })).body).toEqual({ attempt_id: attemptId, state: 'queued', boot_id: bootId })

    release(blocker.filename)
    await waitFor(() => ofAttempt(attemptId, 'started').length === 1, 'target started')
    expect((await replay()).body).toEqual({ attempt_id: attemptId, state: 'running', boot_id: bootId })

    const conflict = await post(app, other.filename, { corpusId: ids.one, attemptId })
    expect([conflict.status, conflict.body]).toEqual([409, { error: 'attemptId already used', boot_id: bootId }])
    const otherCorpus = await post(app, target.filename, { corpusId: ids.two, attemptId })
    expect([otherCorpus.status, otherCorpus.body]).toEqual([409, { error: 'attemptId already used', boot_id: bootId }])

    release(target.filename)
    await waitFor(() => ofAttempt(attemptId, 'done').length === 1, 'target done')
    expect((await replay()).body).toEqual({ attempt_id: attemptId, state: 'failed', boot_id: bootId })
    await drain(harness, ids.one)
    await drain(harness, ids.two)
    expect(ofAttempt(attemptId, 'started')).toHaveLength(1)
    expect(pageCountsFor(target.filename)).toHaveLength(1)
    expect(pageCountsFor(other.filename)).toEqual([])
  }, 20_000)

  test("a second user's same id is a separate attempt", async () => {
    const { app, ofAttempt } = makeApp()
    const mine = stage('owner')
    const theirs = stage('other')
    release(mine.filename)
    release(theirs.filename)
    const attemptId = newId()
    expect((await post(app, mine.filename, { corpusId: ids.one, attemptId })).status).toBe(202)
    const second = await post(app, theirs.filename, { corpusId: ids.one, attemptId }, 'other')
    expect([second.status, second.body.state]).toEqual([202, 'queued'])
    await waitFor(() => ofAttempt(attemptId, 'done').length === 2, 'both runs done')
    expect(ofAttempt(attemptId, 'started').map(({ target }) => target)).toEqual([{ userId: ids.owner }, { userId: ids.other }])
  }, 15_000)

  test('a replay skips the filesystem; a new id for the same gone file answers 404; lost write access answers 403', async () => {
    const harness = makeApp()
    const { app, ofAttempt } = harness
    const { filename, baseName } = stage('other')
    release(filename)
    const attemptId = newId()
    const first = await post(app, filename, { corpusId: ids.one, attemptId }, 'other')
    expect(first.status).toBe(202)
    await waitFor(() => ofAttempt(attemptId, 'done').length === 1, 'done')
    fs.rmSync(path.join(uploadsDir, filename))
    fs.rmSync(path.join(bibDir, 'corpora', String(ids.one), baseName), { recursive: true, force: true })

    const replay = await post(app, filename, { corpusId: ids.one, attemptId }, 'other')
    expect([replay.status, replay.body]).toEqual([202, { attempt_id: attemptId, state: 'failed', boot_id: first.body.boot_id }])
    const fresh = await post(app, filename, { corpusId: ids.one, attemptId: newId() }, 'other')
    expect([fresh.status, fresh.body]).toEqual([404, {
      error: 'Uploaded PDF not found (and no extracted pages exist). Please re-upload the PDF.',
      boot_id: first.body.boot_id,
    }])

    withDb((db) => db.prepare("UPDATE user_corpora SET role = 'viewer' WHERE user_id = ? AND corpus_id = ?").run(ids.other, ids.one))
    try {
      const refused = await post(app, filename, { corpusId: ids.one, attemptId }, 'other')
      expect(refused.status).toBe(403)
    } finally {
      withDb((db) => db.prepare("UPDATE user_corpora SET role = 'editor' WHERE user_id = ? AND corpus_id = ?").run(ids.other, ids.one))
    }
    await drain(harness, ids.one, 'other')
    expect(ofAttempt(attemptId, 'started')).toHaveLength(1)
  }, 15_000)

  test('a retry from an earlier process answers 412 boot_changed and starts nothing, not even corpora/', async () => {
    const harness = makeApp()
    const { app, events } = harness
    const { filename } = stage()
    release(filename)
    fs.rmSync(path.join(bibDir, 'corpora'), { recursive: true, force: true })
    const attemptId = newId()
    const res = await post(app, filename, { corpusId: ids.one, attemptId, expectedBootId: 'an-earlier-boot-id' })
    expect(res.status).toBe(412)
    expect(res.body).toMatchObject({ error: 'Server restarted', code: 'boot_changed' })
    const me = await request(app).get('/api/auth/me').set('Authorization', `Bearer ${tokens.owner}`)
    expect(res.body.boot_id).toBe(me.body.boot_id)
    // Checked before the sentinel run, which creates corpora/ itself.
    expect(fs.existsSync(path.join(bibDir, 'corpora'))).toBe(false)
    expect((await status(app, attemptId)).body).toEqual({ state: 'unknown', boot_id: me.body.boot_id })
    const sentinelId = await drain(harness)
    expect(events.every(({ event }) => event.attempt_id === sentinelId)).toBe(true)
    expect(pageCountsFor(filename)).toEqual([])
  })

  test('cap pressure: a full map of live entries answers 429; an expired terminal entry is evicted', async () => {
    const { app, ofAttempt } = makeApp({ cap: 3 })
    const one = stage()
    const two = stage()
    const three = stage()
    const four = stage()
    release(one.filename)
    const id1 = newId()
    const id2 = newId()
    const id3 = newId()
    // Attempt 1's reply is discarded; it runs to 'failed'.
    void post(app, one.filename, { corpusId: ids.one, attemptId: id1 }).then(() => {})
    await waitFor(() => ofAttempt(id1, 'done').length === 1, 'attempt 1 done')
    // Attempts 2 and 3 run in two corpora (one extraction per corpus at a time).
    expect((await post(app, two.filename, { corpusId: ids.two, attemptId: id2 })).status).toBe(202)
    expect((await post(app, three.filename, { corpusId: ids.three, attemptId: id3 })).status).toBe(202)
    await waitFor(() => ofAttempt(id2, 'started').length === 1 && ofAttempt(id3, 'started').length === 1, 'attempts 2 and 3 running')
    expect((await status(app, id2)).body.state).toBe('running')
    expect((await status(app, id3)).body.state).toBe('running')

    release(four.filename)
    const full = await post(app, four.filename, { corpusId: ids.one, attemptId: newId() })
    expect([full.status, full.body]).toEqual([429, { error: 'Too many extractions in progress', boot_id: full.body.boot_id }])
    expect(typeof full.body.boot_id).toBe('string')
    const replay1 = await post(app, one.filename, { corpusId: ids.one, attemptId: id1 })
    expect([replay1.status, replay1.body.state]).toEqual([202, 'failed'])

    clock.t += HOUR + 1
    const id4 = newId()
    const accepted = await post(app, four.filename, { corpusId: ids.one, attemptId: id4 })
    expect([accepted.status, accepted.body.state]).toEqual([202, 'queued'])
    expect((await status(app, id1)).body.state).toBe('unknown')
    expect((await status(app, id2)).body.state).toBe('running')
    expect((await status(app, id3)).body.state).toBe('running')

    release(two.filename)
    release(three.filename)
    await waitFor(() => [id2, id3, id4].every((id) => ofAttempt(id, 'done').length === 1), 'remaining runs done')
    // Corpus one's queue is FIFO: a run the 429 had enqueued, or a second run
    // of the replayed attempt 1, would have shown before attempt 4's.
    expect(ofAttempt(id1, 'started')).toHaveLength(1)
    expect(pageCountsFor(four.filename)).toHaveLength(1)
  }, 20_000)

  test("per-user limit: one user's live entries answer 429 without exhausting the cap for another", async () => {
    const harness = makeApp({ cap: 4, perUser: 2 })
    const { app, ofAttempt } = harness
    const mine = [stage(), stage(), stage()]
    for (const { filename } of mine) release(filename)
    const myIds = [newId(), newId()]
    for (let i = 0; i < 2; i += 1) {
      expect((await post(app, mine[i].filename, { corpusId: ids.one, attemptId: myIds[i] })).status).toBe(202)
    }
    await waitFor(() => myIds.every((id) => ofAttempt(id, 'done').length === 1), 'own runs done')
    // Both terminal but inside the replay window: still live for the limit.
    const third = await post(app, mine[2].filename, { corpusId: ids.one, attemptId: newId() })
    expect([third.status, third.body.error]).toEqual([429, 'Too many extractions in progress'])
    const theirs = [stage('other'), stage('other')]
    for (const { filename } of theirs) release(filename)
    const theirIds = [newId(), newId()]
    for (let i = 0; i < 2; i += 1) {
      const res = await post(app, theirs[i].filename, { corpusId: ids.one, attemptId: theirIds[i] }, 'other')
      expect([res.status, res.body.state]).toEqual([202, 'queued'])
    }
    await waitFor(() => theirIds.every((id) => ofAttempt(id, 'done').length === 1), 'their runs done')
    expect(pageCountsFor(mine[2].filename)).toEqual([])
  }, 20_000)

  test('the status endpoint: queued, running, failed for a zero-yield run; unknown for another user and an unknown id', async () => {
    const { app, ofAttempt } = makeApp()
    const blocker = stage()
    const target = stage()
    const blockerId = newId()
    const attemptId = newId()
    expect((await post(app, blocker.filename, { corpusId: ids.one, attemptId: blockerId })).status).toBe(202)
    await waitFor(() => ofAttempt(blockerId, 'started').length === 1, 'blocker started')
    const first = await post(app, target.filename, { corpusId: ids.one, attemptId })
    const bootId = first.body.boot_id
    expect((await status(app, attemptId)).body).toEqual({ state: 'queued', boot_id: bootId })
    release(blocker.filename)
    await waitFor(() => ofAttempt(attemptId, 'started').length === 1, 'target started')
    expect((await status(app, attemptId)).body).toEqual({ state: 'running', boot_id: bootId })
    release(target.filename)
    await waitFor(() => ofAttempt(attemptId, 'done').length === 1, 'target done')
    expect(ofAttempt(attemptId, 'done')[0].event.status).toBe('failed')
    expect((await status(app, attemptId)).body).toEqual({ state: 'failed', boot_id: bootId })
    expect((await status(app, attemptId, 'other')).body).toEqual({ state: 'unknown', boot_id: bootId })
    expect((await status(app, newId())).body).toEqual({ state: 'unknown', boot_id: bootId })
  }, 20_000)
})
