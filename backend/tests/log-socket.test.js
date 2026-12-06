import fs from 'node:fs'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import Database from 'better-sqlite3'
import bcrypt from 'bcryptjs'
import jwt from 'jsonwebtoken'
import request from 'supertest'
import WebSocket from 'ws'
import { jest } from '@jest/globals'

const authConfig = { jwtSecret: 's', adminUsername: 'admin' }
const sign = (userId, opts = {}) => jwt.sign({ sub: userId, username: 'x' }, authConfig.jwtSecret, opts)
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

// The end-to-end case runs a real extraction POST; a fake interpreter stands
// in for every Python child (each exits at once, the run ends 'failed').
const FAKE_PYTHON = `#!/usr/bin/env node
process.exit(0)
`
const E2E_ENV = {
  RAG_FEEDER_JWT_SECRET: 'log-socket-e2e-secret',
  RAG_ADMIN_USER: 'log-socket-e2e-admin',
  RAG_ADMIN_PASSWORD: 'log-socket-e2e-admin-password',
}

describe('log WebSocket', () => {
  let tmpDir = ''
  let authDb
  let attachLogSocket
  const servers = []
  const sockets = []
  const ids = {}
  const savedEnv = {}
  let appModule

  beforeAll(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dt-log-socket-'))
    process.env.RAG_FEEDER_DB_PATH = path.join(tmpDir, 'app.db')
    const fakePython = path.join(tmpDir, 'fake-python')
    fs.writeFileSync(fakePython, FAKE_PYTHON)
    fs.chmodSync(fakePython, 0o755)
    fs.mkdirSync(path.join(tmpDir, 'uploads'))
    const env = {
      ...E2E_ENV,
      RAG_FEEDER_PYTHON: fakePython,
      RAG_FEEDER_UPLOADS_DIR: path.join(tmpDir, 'uploads'),
      RAG_FEEDER_ARTIFACTS_DIR: path.join(tmpDir, 'artifacts'),
      RAG_FEEDER_STUB: undefined,
    }
    for (const [key, value] of Object.entries(env)) {
      savedEnv[key] = process.env[key]
      if (value === undefined) delete process.env[key]
      else process.env[key] = value
    }
    appModule = await import('../src/app.js')
    ;({ attachLogSocket } = await import('../src/logSocket.js'))
    authDb = new Database(path.join(tmpDir, 'auth.db'))
    appModule.ensureAuthSchema(authDb)
    const addUser = (username) =>
      Number(
        authDb
          .prepare("INSERT INTO users (username, password_hash) VALUES (?, 'x')")
          .run(username).lastInsertRowid
      )
    ids.admin = addUser('admin')
    ids.member = addUser('member')
    ids.revoked = addUser('revoked')
    ids.deleted = addUser('deleted')
    ids.member2 = addUser('member2')
    ids.member3 = addUser('member3')
    const grant = authDb.prepare("INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, 'viewer')")
    grant.run(ids.member, 1)
    grant.run(ids.member3, 1)
    grant.run(ids.revoked, 1)
    grant.run(ids.revoked, 3)
    grant.run(ids.deleted, 1)
    grant.run(ids.member2, 2)
  })

  afterAll(async () => {
    sockets.forEach((ws) => ws.terminate())
    await Promise.all(
      servers.map(
        ({ server, logSocket }) =>
          new Promise((resolve) => {
            logSocket.close()
            server.close(() => resolve())
          })
      )
    )
    authDb?.close()
    delete process.env.RAG_FEEDER_DB_PATH
    for (const [key, value] of Object.entries(savedEnv)) {
      if (value === undefined) delete process.env[key]
      else process.env[key] = value
    }
    if (tmpDir) fs.rmSync(tmpDir, { recursive: true, force: true })
  })

  const start = async (opts = {}) => {
    const server = http.createServer()
    const appended = []
    const logSocket = attachLogSocket(server, {
      authDb,
      authConfig,
      isStub: () => false,
      appendLogLine: (line) => appended.push(line),
      ...opts,
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    const entry = { server, logSocket, appended, url: `ws://127.0.0.1:${server.address().port}/api/ws` }
    servers.push(entry)
    return entry
  }

  const connect = (url, protocols) => {
    const ws = protocols ? new WebSocket(url, protocols) : new WebSocket(url)
    sockets.push(ws)
    const messages = []
    ws.on('message', (data) => messages.push(String(data)))
    const closed = new Promise((resolve) => ws.on('close', (code) => resolve(code)))
    const opened = new Promise((resolve, reject) => {
      ws.on('open', resolve)
      ws.on('error', reject)
    })
    const waitFor = async (predicate) => {
      for (let i = 0; i < 200; i += 1) {
        if (messages.some(predicate)) return
        await delay(10)
      }
      throw new Error('timed out waiting for message')
    }
    return { ws, messages, closed, opened, waitFor }
  }

  const SENTINEL = (corpusId) => ({ type: 'sentinel', corpus_id: corpusId })
  const isSentinel = (m) => m.includes('"sentinel"')

  const emitMixed = (logSocket) => {
    logSocket.broadcast('[get_bib_pages][corpus=1] a')
    logSocket.broadcast('[get_bib_pages][corpus=2] b')
    logSocket.broadcast('[get_bib_pages][corpus=none] c')
    logSocket.broadcastEvent({ type: 't', corpus_id: 1 })
    logSocket.broadcastEvent({ type: 't', corpus_id: null })
  }

  test('no protocol/token -> close 4401 unauthorized', async () => {
    const { url } = await start()
    const client = connect(url)
    await client.opened
    expect(await client.closed).toBe(4401)
  })

  test('rejected peer sending a malformed frame does not crash the server', async () => {
    const { url, logSocket } = await start()
    // Without a server-side 'error' listener the receiver error is emitted
    // unhandled and fails this test (and would crash the backend process).
    const consoleError = jest.spyOn(console, 'error').mockImplementation(() => {})
    const client = connect(url)
    client.ws.on('error', () => {})
    // Write synchronously on 'open', before the client has processed the
    // server's 4401 close frame. An unmasked text frame is an invalid
    // client->server frame and triggers a server-side receiver error.
    client.ws.on('open', () => client.ws._socket.write(Buffer.from([0x81, 0x01, 0x78])))
    try {
      expect([4401, 1002, 1006]).toContain(await client.closed)
      expect(consoleError).toHaveBeenCalledWith('WebSocket error:', expect.any(RangeError))
    } finally {
      consoleError.mockRestore()
    }

    const next = connect(url, ['bearer', sign(ids.admin)])
    await next.opened
    logSocket.broadcastEvent(SENTINEL(null))
    await next.waitFor(isSentinel)
  })

  test('invalid or expired token -> close 4401', async () => {
    const { url } = await start()
    const bad = [
      jwt.sign({ sub: ids.member }, 'wrong-secret'),
      sign(ids.member, { expiresIn: -10 }),
      sign(999999),
      'not-a-jwt',
    ]
    for (const token of bad) {
      const client = connect(url, ['bearer', token])
      await client.opened
      expect(await client.closed).toBe(4401)
    }
  })

  test('member receives own-corpus lines and events only', async () => {
    const { url, logSocket, appended } = await start()
    const client = connect(url, ['bearer', sign(ids.member)])
    await client.opened
    emitMixed(logSocket)
    logSocket.broadcastEvent(SENTINEL(1))
    await client.waitFor(isSentinel)
    const received = client.messages.filter((m) => !isSentinel(m))
    expect(received).toHaveLength(2)
    expect(received[0]).toMatch(/^\[\d{4}-\d{2}-\d{2}T[^\]]+\] \[get_bib_pages\]\[corpus=1\] a$/)
    expect(JSON.parse(received[1])).toEqual({ type: 't', corpus_id: 1 })
    expect(appended).toHaveLength(3)
    expect(appended[2]).toMatch(/\] \[get_bib_pages\]\[corpus=none\] c$/)
  })

  test('admin receives everything', async () => {
    const { url, logSocket } = await start()
    const client = connect(url, ['bearer', sign(ids.admin)])
    await client.opened
    emitMixed(logSocket)
    logSocket.broadcastEvent(SENTINEL(null))
    await client.waitFor(isSentinel)
    const received = client.messages.filter((m) => !isSentinel(m))
    expect(received).toHaveLength(5)
    expect(received.slice(0, 3).map((m) => m.replace(/^\[[^\]]+\] /, ''))).toEqual([
      '[get_bib_pages][corpus=1] a',
      '[get_bib_pages][corpus=2] b',
      '[get_bib_pages][corpus=none] c',
    ])
  })

  test('revocation takes effect after the memo window', async () => {
    const { url, logSocket } = await start({ membershipTtlMs: 10 })
    const client = connect(url, ['bearer', sign(ids.revoked)])
    await client.opened
    logSocket.broadcast('[get_bib_pages][corpus=1] before')
    logSocket.broadcastEvent(SENTINEL(3))
    await client.waitFor(isSentinel)
    expect(client.messages.some((m) => m.endsWith('before'))).toBe(true)

    authDb.prepare('DELETE FROM user_corpora WHERE user_id = ? AND corpus_id = 1').run(ids.revoked)
    await delay(30)
    client.messages.length = 0
    logSocket.broadcast('[get_bib_pages][corpus=1] after')
    logSocket.broadcastEvent({ type: 't', corpus_id: 1 })
    logSocket.broadcastEvent(SENTINEL(3))
    await client.waitFor(isSentinel)
    expect(client.messages.filter((m) => !isSentinel(m))).toEqual([])
  })

  test('deleted user receives nothing after the memo expires', async () => {
    const { url, logSocket } = await start({ membershipTtlMs: 10 })
    const victim = connect(url, ['bearer', sign(ids.deleted)])
    const admin = connect(url, ['bearer', sign(ids.admin)])
    await Promise.all([victim.opened, admin.opened])
    logSocket.broadcast('[get_bib_pages][corpus=1] before')
    await victim.waitFor((m) => m.endsWith('before'))

    authDb.prepare('DELETE FROM users WHERE id = ?').run(ids.deleted)
    await delay(30)
    victim.messages.length = 0
    emitMixed(logSocket)
    logSocket.broadcastEvent(SENTINEL(null))
    await admin.waitFor(isSentinel)
    await delay(50)
    expect(victim.messages).toEqual([])
  })

  test('the live socket classifies by the writer prefix', async () => {
    const { url, logSocket } = await start()
    const member = connect(url, ['bearer', sign(ids.member)])
    const admin = connect(url, ['bearer', sign(ids.admin)])
    await Promise.all([member.opened, admin.opened])
    logSocket.broadcast('[get_bib_pages] failed: corpus=1 boom')
    logSocket.broadcast('[x][corpus=1] a')
    logSocket.broadcastEvent(SENTINEL(1))
    await Promise.all([member.waitFor(isSentinel), admin.waitFor(isSentinel)])
    expect(member.messages.filter((m) => !isSentinel(m))).toEqual([])
    expect(admin.messages.filter((m) => !isSentinel(m)).map((m) => m.replace(/^\[[^\]]+\] /, ''))).toEqual([
      '[get_bib_pages] failed: corpus=1 boom',
      '[x][corpus=1] a',
    ])
  })

  test('a multiline broadcast is one escaped record', async () => {
    const { url, logSocket, appended } = await start()
    const one = connect(url, ['bearer', sign(ids.member)])
    const two = connect(url, ['bearer', sign(ids.member2)])
    await Promise.all([one.opened, two.opened])
    logSocket.broadcast('[get_bib_pages][corpus=1] a\n[get_bib_pages][corpus=2] b')
    logSocket.broadcastEvent(SENTINEL(1))
    logSocket.broadcastEvent(SENTINEL(2))
    await Promise.all([one.waitFor(isSentinel), two.waitFor(isSentinel)])
    expect(appended).toHaveLength(1)
    expect(appended[0]).toContain('\\n')
    expect(appended[0]).not.toMatch(/[\r\n]/)
    expect(appended[0]).toMatch(/\] \[get_bib_pages\]\[corpus=1\] a\\n\[get_bib_pages\]\[corpus=2\] b$/)
    expect(one.messages.filter((m) => !isSentinel(m))).toEqual([appended[0]])
    expect(two.messages.filter((m) => !isSentinel(m))).toEqual([])
  })

  test('stub mode: no token required, everything delivered', async () => {
    const { url, logSocket } = await start({ isStub: () => true })
    const client = connect(url)
    await client.opened
    emitMixed(logSocket)
    logSocket.broadcastEvent(SENTINEL(null))
    await client.waitFor(isSentinel)
    expect(client.messages.filter((m) => !isSentinel(m))).toHaveLength(5)
    expect(client.ws.readyState).toBe(WebSocket.OPEN)
  })

  test('handleProtocols selects bearer', async () => {
    const { url } = await start()
    const client = connect(url, ['bearer', sign(ids.member)])
    await client.opened
    expect(client.ws.protocol).toBe('bearer')
    await delay(20)
    expect(client.ws.readyState).toBe(WebSocket.OPEN)
  })
  // FE-73, spec D8: a frame that carries an attempt id goes to the initiating
  // user's sockets only, and the user id never leaves the server.
  test('an attempt-bearing frame reaches only the initiator, without user_id', async () => {
    const { url, logSocket } = await start()
    const one = connect(url, ['bearer', sign(ids.member)])
    const three = connect(url, ['bearer', sign(ids.member3)])
    await Promise.all([one.opened, three.opened])
    const frame = { kind: 'extraction', event: 'started', corpus_id: 1, filename: 'p.pdf', attempt_id: 'attempt-0001' }
    logSocket.broadcastEvent({ ...frame, user_id: ids.member }, { userId: ids.member })
    logSocket.broadcastEvent({ kind: 'extraction', event: 'started', corpus_id: 1, filename: 'q.pdf' })
    logSocket.broadcastEvent(SENTINEL(1))
    await Promise.all([one.waitFor(isSentinel), three.waitFor(isSentinel)])
    expect(one.messages.filter((m) => !isSentinel(m)).map((m) => JSON.parse(m))).toEqual([
      frame,
      { kind: 'extraction', event: 'started', corpus_id: 1, filename: 'q.pdf' },
    ])
    expect(three.messages.filter((m) => !isSentinel(m)).map((m) => JSON.parse(m))).toEqual([
      { kind: 'extraction', event: 'started', corpus_id: 1, filename: 'q.pdf' },
    ])
  })

  test("end to end: a member's extraction POST sends its started frame to that member's socket only", async () => {
    const consoleSpies = ['log', 'warn', 'error'].map((method) => jest.spyOn(console, method).mockImplementation(() => {}))
    let liveSocket = null
    // index.js's forwarder: broadcastEvent(payload, target) passes target through.
    const app = appModule.createApp({
      broadcast: (line) => liveSocket?.broadcast(line),
      broadcastEvent: (payload, target) => liveSocket?.broadcastEvent(payload, target),
    })
    try {
      const db = app.authDb
      const password = 'e2e-password'
      const addUser = (username) => Number(db.prepare(
        `INSERT INTO users (username, password_hash, email, account_status, password_set_at)
         VALUES (?, ?, ?, 'active', CURRENT_TIMESTAMP)`
      ).run(username, bcrypt.hashSync(password, 4), `${username}@example.test`).lastInsertRowid)
      const first = addUser('e2e-first')
      const second = addUser('e2e-second')
      const corpusId = Number(db.prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)').run('E2E', first).lastInsertRowid)
      const member = db.prepare('INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, ?)')
      member.run(first, corpusId, 'owner')
      member.run(second, corpusId, 'editor')
      db.prepare('UPDATE users SET last_corpus_id = ? WHERE id IN (?, ?)').run(corpusId, first, second)
      const filename = '00000000-0000-4000-8000-000000000001-e2e.pdf'
      fs.writeFileSync(path.join(tmpDir, 'uploads', filename), '%PDF-1.4\n%%EOF\n')
      db.prepare('INSERT INTO staged_uploads (filename, user_id) VALUES (?, ?)').run(filename, first)
      const tokens = {}
      for (const [who, username] of [['first', 'e2e-first'], ['second', 'e2e-second']]) {
        const login = await request(app).post('/api/auth/login').send({ username, password })
        expect(login.status).toBe(200)
        tokens[who] = login.body.token
      }

      const server = http.createServer()
      liveSocket = attachLogSocket(server, {
        authDb: db,
        authConfig: { jwtSecret: E2E_ENV.RAG_FEEDER_JWT_SECRET, adminUsername: E2E_ENV.RAG_ADMIN_USER },
        isStub: () => false,
      })
      await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
      servers.push({ server, logSocket: liveSocket })
      const wsUrl = `ws://127.0.0.1:${server.address().port}/api/ws`
      const one = connect(wsUrl, ['bearer', tokens.first])
      const two = connect(wsUrl, ['bearer', tokens.second])
      await Promise.all([one.opened, two.opened])

      const attemptId = 'e2e-attempt-0001'
      const res = await request(app)
        .post(`/api/extract-bibliography/${filename}`)
        .set('Authorization', `Bearer ${tokens.first}`)
        .send({ corpusId, attemptId })
      expect(res.status).toBe(202)
      const isFrame = (event) => (m) => m.startsWith('{') && JSON.parse(m).kind === 'extraction' && JSON.parse(m).event === event
      await one.waitFor(isFrame('done'))
      liveSocket.broadcastEvent(SENTINEL(corpusId))
      await two.waitFor(isSentinel)
      const started = one.messages.filter(isFrame('started')).map((m) => JSON.parse(m))
      expect(started).toEqual([{ kind: 'extraction', event: 'started', corpus_id: corpusId, base_name: path.basename(filename, '.pdf'), filename, attempt_id: attemptId }])
      expect(two.messages.filter((m) => m.startsWith('{') && JSON.parse(m).kind === 'extraction')).toEqual([])
      // The text lines keep today's corpus delivery.
      expect(two.messages.some((m) => m.includes('[extract-status]') && m.includes(filename))).toBe(true)
    } finally {
      consoleSpies.forEach((spy) => spy.mockRestore())
    }
  }, 15_000)
})
