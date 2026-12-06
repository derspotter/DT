// BE-60, spec D7: each corpus extracts into its own page directory under
// BIB_OUTPUT_DIR/corpora/<corpus>, artifact paths are checked (real
// directories, strictly inside the root) before anything is enqueued, and
// every success path counts only the run's own corpus's ingest rows. A fake
// interpreter stands in for Python (as in extraction-models-route.test.js).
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
  console.log('3')
} else if (script === 'llm_upload_pdf.py') {
  console.log(JSON.stringify({ name: 'files/fake-upload' }))
} else if (script === 'llm_delete_upload.py') {
  console.log(JSON.stringify({ deleted: true }))
} else if (script === 'get_bib_pages.py') {
  const code = Number(env.FAKE_GET_BIB_EXIT ?? '0')
  if (code === 0) {
    const input = argAfter('--input-pdf')
    const base = path.basename(input, path.extname(input))
    const dir = path.join(argAfter('--output-dir'), base)
    fs.mkdirSync(dir, { recursive: true })
    fs.writeFileSync(path.join(dir, 'page_1.pdf'), '%PDF-1.4\\n%%EOF\\n')
    const sidecar = path.join(dir, 'source_metadata.json')
    if (env.FAKE_SIDECAR_LINK) fs.symlinkSync(env.FAKE_SIDECAR_LINK, sidecar)
    else fs.writeFileSync(sidecar, JSON.stringify({ source_metadata: { title: 'Fresh title ' + argAfter('--output-dir') } }))
  }
  process.exit(code)
} else if (script === 'APIscraper_v2.py') {
  // FAKE_ROW_CORPUS: 'own' writes a row for the run's corpus, a number writes
  // one for that corpus, unset writes nothing.
  const target = env.FAKE_ROW_CORPUS
  if (target) {
    const Database = require(env.FAKE_SQLITE_MODULE)
    const db = new Database(argAfter('--db-path'))
    const corpus = target === 'own' ? Number(argAfter('--corpus-id')) : Number(target)
    db.prepare('INSERT INTO ingest_entries (ingest_source, corpus_id) VALUES (?, ?)').run(argAfter('--ingest-source'), corpus)
    db.close()
  }
  console.log('fake APIscraper done')
}
process.exit(0)
`

describe('/api/extract-bibliography per-corpus artifacts (BE-60)', () => {
  let app
  let tmpDir = ''
  let dbPath = ''
  let uploadsDir = ''
  let bibDir = ''
  let outsideDir = ''
  let logPath = ''
  const events = []
  const sent = []
  const tokens = {}
  const ids = {}
  const saved = {}
  const silenced = []
  const password = 'corpora-password'
  const EXTRACT_MISSING = 'Uploaded PDF not found (and no extracted pages exist). Please re-upload the PDF.'
  const PDF = '%PDF-1.4\n%%EOF\n'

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
  const readLog = () =>
    fs.existsSync(logPath)
      ? fs.readFileSync(logPath, 'utf8').split('\n').filter(Boolean).map((line) => JSON.parse(line))
      : []
  const argAfter = (entry, flag) => entry.args[entry.args.indexOf(flag) + 1]
  const runsOf = (script) => readLog().filter((entry) => entry.script === script)
  const doneEvent = (filename, corpusId) =>
    events.find((e) => e.kind === 'extraction' && e.event === 'done' && e.filename === filename && e.corpus_id === corpusId)

  const waitFor = async (predicate, what) => {
    const deadline = Date.now() + 10_000
    while (!predicate()) {
      if (Date.now() > deadline) throw new Error(`${what} did not happen; log: ${JSON.stringify(readLog())}`)
      await new Promise((resolve) => setTimeout(resolve, 25))
    }
  }

  let counter = 0
  // A staged upload owned by `owner`; the file is written unless `onDisk` is false.
  const stage = ({ onDisk = true } = {}) => {
    counter += 1
    const filename = `00000000-0000-4000-8000-${String(counter).padStart(12, '0')}-paper.pdf`
    if (onDisk) fs.writeFileSync(path.join(uploadsDir, filename), PDF)
    withDb((db) => db.prepare('INSERT INTO staged_uploads (filename, user_id) VALUES (?, ?)').run(filename, ids.owner))
    return { filename, baseName: path.basename(filename, '.pdf') }
  }
  const post = (filename, corpusId, who = 'owner') =>
    request(app)
      .post(`/api/extract-bibliography/${encodeURIComponent(filename)}`)
      .set('Authorization', `Bearer ${tokens[who]}`)
      .send({ corpusId })
  // Posts, expects the 202, waits for the done event and a timer round so the
  // task's finally (shared-upload cleanup, queue release) has run.
  const extract = async (filename, corpusId) => {
    const res = await post(filename, corpusId)
    expect([res.status, res.body?.error]).toEqual([202, undefined])
    await waitFor(() => doneEvent(filename, corpusId), `extraction of ${filename} into ${corpusId}`)
    await waitFor(
      () => !runsOf('llm_upload_pdf.py').length || runsOf('llm_delete_upload.py').length >= runsOf('llm_upload_pdf.py').length,
      'shared upload cleanup'
    )
    await new Promise((resolve) => setTimeout(resolve, 25))
    return doneEvent(filename, corpusId)
  }
  const writePages = (dir) => {
    fs.mkdirSync(dir, { recursive: true })
    fs.writeFileSync(path.join(dir, 'page_1.pdf'), PDF)
  }
  const metadataTitle = (corpusId, baseName) =>
    withDb((db) => db.prepare('SELECT title FROM ingest_source_metadata WHERE corpus_id = ? AND ingest_source = ?').get(corpusId, baseName))?.title ?? null

  beforeAll(async () => {
    for (const method of ['log', 'warn', 'error']) silenced.push(jest.spyOn(console, method).mockImplementation(() => {}))
    tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'dt-extraction-corpora-')))
    dbPath = path.join(tmpDir, 'corpora.db')
    uploadsDir = path.join(tmpDir, 'uploads')
    fs.mkdirSync(uploadsDir)
    bibDir = path.join(tmpDir, 'artifacts', 'bibliographies')
    outsideDir = path.join(tmpDir, 'outside')
    fs.mkdirSync(outsideDir)
    logPath = path.join(tmpDir, 'fake-python.log')
    const fakePython = path.join(tmpDir, 'fake-python')
    fs.writeFileSync(fakePython, FAKE_PYTHON)
    fs.chmodSync(fakePython, 0o755)
    setEnv('RAG_FEEDER_DB_PATH', dbPath)
    setEnv('RAG_FEEDER_PYTHON', fakePython)
    setEnv('RAG_FEEDER_UPLOADS_DIR', uploadsDir)
    setEnv('RAG_FEEDER_ARTIFACTS_DIR', path.join(tmpDir, 'artifacts'))
    setEnv('FAKE_PY_LOG', logPath)
    setEnv('FAKE_SQLITE_MODULE', require.resolve('better-sqlite3'))
    setEnv('FAKE_GET_BIB_EXIT', '0')
    setEnv('FAKE_ROW_CORPUS', 'own')
    setEnv('FAKE_SIDECAR_LINK', undefined)
    setEnv('RAG_FEEDER_JWT_SECRET', 'corpora-secret')
    setEnv('RAG_ADMIN_USER', 'corpora-admin')
    setEnv('RAG_ADMIN_PASSWORD', 'corpora-admin-password')
    setEnv('RAG_FEEDER_STUB', undefined)

    const { createApp } = await import('../src/app.js')
    app = createApp({ broadcast: (line) => sent.push(line), broadcastEvent: (event) => events.push(event) })
    withDb((db) => {
      db.exec('CREATE TABLE IF NOT EXISTS ingest_entries (id INTEGER PRIMARY KEY, ingest_source TEXT, corpus_id INTEGER)')
      const insertUser = (name) => Number(db.prepare(
        `INSERT INTO users (username, password_hash, email, account_status, password_set_at)
         VALUES (?, ?, ?, 'active', CURRENT_TIMESTAMP)`
      ).run(name, bcrypt.hashSync(password, 4), `${name}@example.test`).lastInsertRowid)
      const insertCorpus = (name, ownerId) => Number(
        db.prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)').run(name, ownerId).lastInsertRowid
      )
      ids.owner = insertUser('corpora-owner')
      ids.other = insertUser('corpora-other')
      ids.one = insertCorpus('One', ids.owner)
      ids.two = insertCorpus('Two', ids.owner)
      const member = db.prepare('INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, ?)')
      member.run(ids.owner, ids.one, 'owner')
      member.run(ids.owner, ids.two, 'owner')
      member.run(ids.other, ids.one, 'editor')
      member.run(ids.other, ids.two, 'editor')
      db.prepare('UPDATE users SET last_corpus_id = ? WHERE id IN (?, ?)').run(ids.one, ids.owner, ids.other)
    })
    for (const who of ['owner', 'other']) {
      const login = await request(app).post('/api/auth/login').send({ username: `corpora-${who}`, password })
      expect(login.status).toBe(200)
      tokens[who] = login.body.token
    }
  })

  afterAll(() => {
    for (const spy of silenced) spy.mockRestore()
    for (const [key, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[key]
      else process.env[key] = value
    }
    if (tmpDir) fs.rmSync(tmpDir, { recursive: true, force: true })
  })

  beforeEach(() => {
    fs.writeFileSync(logPath, '')
    events.length = 0
    sent.length = 0
    process.env.FAKE_GET_BIB_EXIT = '0'
    process.env.FAKE_ROW_CORPUS = 'own'
    delete process.env.FAKE_SIDECAR_LINK
  })

  test('a fresh root: the first extraction creates corpora/ as a real directory', async () => {
    fs.rmSync(path.join(bibDir, 'corpora'), { recursive: true, force: true })
    expect(fs.existsSync(bibDir)).toBe(true)
    const { filename } = stage()
    expect((await extract(filename, ids.one)).status).toBe('success')
    const stat = fs.lstatSync(path.join(bibDir, 'corpora'))
    expect(stat.isDirectory() && !stat.isSymbolicLink()).toBe(true)
    expect(runsOf('get_bib_pages.py').map((e) => argAfter(e, '--output-dir'))).toEqual([path.join(bibDir, 'corpora', String(ids.one))])
  }, 15_000)

  test('two corpora extracting one upload use their own page directories and sidecars', async () => {
    const { filename, baseName } = stage()
    expect((await extract(filename, ids.one)).status).toBe('success')
    expect((await extract(filename, ids.two)).status).toBe('success')
    const outputs = runsOf('get_bib_pages.py').map((e) => argAfter(e, '--output-dir'))
    expect(outputs).toEqual([path.join(bibDir, 'corpora', String(ids.one)), path.join(bibDir, 'corpora', String(ids.two))])
    const inputs = runsOf('APIscraper_v2.py').map((e) => [argAfter(e, '--corpus-id'), argAfter(e, '--input-dir')])
    expect(inputs).toEqual([
      [String(ids.one), path.join(outputs[0], baseName)],
      [String(ids.two), path.join(outputs[1], baseName)],
    ])
    expect(metadataTitle(ids.one, baseName)).toBe(`Fresh title ${outputs[0]}`)
    expect(metadataTitle(ids.two, baseName)).toBe(`Fresh title ${outputs[1]}`)
    expect(fs.existsSync(path.join(bibDir, baseName))).toBe(false)
  }, 15_000)

  test("another corpus's rows are not this run's yield: page mode escalates and fails", async () => {
    process.env.FAKE_ROW_CORPUS = String(ids.one)
    const { filename } = stage()
    const done = await extract(filename, ids.two)
    expect([done.status, done.reason]).toEqual(['failed', 'zero_after_escalation'])
    const modes = runsOf('APIscraper_v2.py').map((e) => argAfter(e, '--extract-mode'))
    expect(modes).toEqual(['page', 'inline', 'inline'])
  }, 15_000)

  test("the early inline fallback counts only its own corpus's rows", async () => {
    process.env.FAKE_GET_BIB_EXIT = '1'
    process.env.FAKE_ROW_CORPUS = String(ids.one)
    const { filename } = stage()
    const done = await extract(filename, ids.two)
    expect(done.status).toBe('failed')
    expect(runsOf('APIscraper_v2.py').map((e) => argAfter(e, '--extract-mode'))).toEqual(['inline'])

    fs.writeFileSync(logPath, '')
    process.env.FAKE_ROW_CORPUS = 'own'
    const second = stage()
    expect((await extract(second.filename, ids.two)).status).toBe('success')
  }, 15_000)

  test('upload gone: the legacy shared directory is reused, scored by corpus', async () => {
    const { filename, baseName } = stage({ onDisk: false })
    const legacy = path.join(bibDir, baseName)
    writePages(legacy)
    process.env.FAKE_ROW_CORPUS = String(ids.one)
    const failed = await extract(filename, ids.two)
    expect([failed.status, failed.mode, failed.reason]).toEqual(['failed', 'page_reuse', 'zero_yield'])
    expect(runsOf('APIscraper_v2.py').map((e) => argAfter(e, '--input-dir'))).toEqual([legacy])
    expect(runsOf('get_bib_pages.py')).toEqual([])

    fs.writeFileSync(logPath, '')
    events.length = 0
    process.env.FAKE_ROW_CORPUS = 'own'
    expect((await extract(filename, ids.two)).status).toBe('success')
    expect(runsOf('APIscraper_v2.py').map((e) => argAfter(e, '--input-dir'))).toEqual([legacy])
  }, 15_000)

  test("upload gone: the corpus's own pages are reused, another corpus's never", async () => {
    const { filename, baseName } = stage({ onDisk: false })
    const own = path.join(bibDir, 'corpora', String(ids.one), baseName)
    writePages(own)
    const refused = await post(filename, ids.two)
    expect([refused.status, refused.body]).toEqual([404, { error: EXTRACT_MISSING }])
    expect(readLog()).toEqual([])
    expect((await extract(filename, ids.one)).status).toBe('success')
    expect(runsOf('APIscraper_v2.py').map((e) => argAfter(e, '--input-dir'))).toEqual([own])
  }, 15_000)

  test('a symlinked corpus directory pointing outside the root answers 404 before any child', async () => {
    const { filename, baseName } = stage()
    const target = path.join(outsideDir, 'corpus-link')
    writePages(path.join(target, baseName))
    fs.mkdirSync(path.join(bibDir, 'corpora'), { recursive: true })
    const link = path.join(bibDir, 'corpora', String(ids.two))
    fs.rmSync(link, { recursive: true, force: true })
    fs.symlinkSync(target, link)
    try {
      const res = await post(filename, ids.two)
      expect([res.status, res.body]).toEqual([404, { error: EXTRACT_MISSING }])
      await new Promise((resolve) => setTimeout(resolve, 100))
      expect(readLog()).toEqual([])
      expect(events).toEqual([])
    } finally {
      fs.unlinkSync(link)
    }
  }, 15_000)

  test('corpora/ itself a symlink outside, with the leaf missing, answers 404 before any child', async () => {
    const { filename } = stage()
    const corpora = path.join(bibDir, 'corpora')
    fs.rmSync(corpora, { recursive: true, force: true })
    const target = path.join(outsideDir, 'corpora-link')
    fs.mkdirSync(target, { recursive: true })
    fs.symlinkSync(target, corpora)
    try {
      const res = await post(filename, ids.two)
      expect([res.status, res.body]).toEqual([404, { error: EXTRACT_MISSING }])
      await new Promise((resolve) => setTimeout(resolve, 100))
      expect(readLog()).toEqual([])
      expect(fs.readdirSync(target)).toEqual([])
    } finally {
      fs.unlinkSync(corpora)
    }
  }, 15_000)

  test('a symlinked source_metadata.json is not read, fresh or reused', async () => {
    const planted = path.join(outsideDir, 'planted.json')
    fs.writeFileSync(planted, JSON.stringify({ source_metadata: { title: 'Planted' } }))
    process.env.FAKE_SIDECAR_LINK = planted
    const fresh = stage()
    expect((await extract(fresh.filename, ids.two)).status).toBe('success')
    expect(fs.lstatSync(path.join(bibDir, 'corpora', String(ids.two), fresh.baseName, 'source_metadata.json')).isSymbolicLink()).toBe(true)
    expect(metadataTitle(ids.two, fresh.baseName)).toBe(null)
    expect(sent).toContain(`[/api/extract-bibliography][corpus=${ids.two}] Source metadata sidecar not found after section extraction.`)

    const reused = stage({ onDisk: false })
    const legacy = path.join(bibDir, reused.baseName)
    writePages(legacy)
    fs.symlinkSync(planted, path.join(legacy, 'source_metadata.json'))
    expect((await extract(reused.filename, ids.two)).status).toBe('success')
    expect(metadataTitle(ids.two, reused.baseName)).toBe(null)

    // Control: a regular sidecar in reused pages is read.
    const control = stage({ onDisk: false })
    const controlDir = path.join(bibDir, control.baseName)
    writePages(controlDir)
    fs.writeFileSync(path.join(controlDir, 'source_metadata.json'), JSON.stringify({ source_metadata: { title: 'Regular' } }))
    expect((await extract(control.filename, ids.two)).status).toBe('success')
    expect(metadataTitle(ids.two, control.baseName)).toBe('Regular')
  }, 20_000)

  test('an unowned name answers 404 before any artifact path is touched', async () => {
    const { filename } = stage()
    const probes = ['existsSync', 'statSync', 'lstatSync', 'readdirSync', 'realpathSync', 'mkdirSync', 'accessSync']
    const touched = []
    const originals = Object.fromEntries(probes.map((name) => [name, fs[name]]))
    const spies = probes.map((name) =>
      jest.spyOn(fs, name).mockImplementation((...args) => {
        if (String(args[0]).startsWith(bibDir)) touched.push([name, String(args[0])])
        return originals[name].apply(fs, args)
      })
    )
    try {
      const res = await post(filename, ids.two, 'other')
      expect([res.status, res.body]).toEqual([404, { error: EXTRACT_MISSING }])
    } finally {
      for (const spy of spies) spy.mockRestore()
    }
    expect(touched).toEqual([])
    expect(readLog()).toEqual([])
  }, 15_000)
})
