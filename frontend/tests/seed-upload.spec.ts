import { expect, test, type Route } from '@playwright/test'
import { FETCH_SEQ_HEADER, afterBodyRead, fetchStats, fulfil, logIn, mePayload, mockLogSocket, settleReads, trackFetches } from './helpers/mockApi'

// Exercises the BibTeX/JSON seed upload flow end-to-end in the real frontend
// with the backend mocked (no auth/DB available in CI): file picker accepts a
// .bib, the upload posts to /api/process_pdf, the client detects the seed kind
// and calls /api/ingest/import-seed, and the result counts render on the item.

let processPdfCalls = 0
const IMPORTED = { added: 2, skipped: 1, corpus_linked: 2, total: 3, errors: [] }
let importResult: Record<string, unknown> = IMPORTED

async function mockApi(route: Route) {
  const url = new URL(route.request().url())
  const path = url.pathname
  const method = route.request().method()

  if (path === '/api/auth/me') {
    return route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        user: { id: 1, username: 'admin', last_corpus_id: 1, is_admin: true },
        corpora: [{ id: 1, name: 'Local research corpus', role: 'owner', owner_username: 'admin' }],
      }),
    })
  }

  if (path === '/api/process_pdf' && method === 'POST') {
    processPdfCalls += 1
    return route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ message: 'File uploaded successfully.', filename: 'stored-seed.bib' }),
    })
  }

  if (path === '/api/ingest/import-seed' && method === 'POST') {
    return route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify(importResult),
    })
  }

  // Permissive defaults so the workspace renders without real data.
  if (path === '/api/corpus') {
    return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ items: [], total: 0, source: 'api', stage_totals: {} }) })
  }
  if (path === '/api/recursion-config') {
    return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ keyword: {} }) })
  }
  const arrayKeyed: Record<string, string> = {
    '/api/seed/sources': 'sources',
    '/api/ingest/runs': 'runs',
    '/api/downloads': 'items',
  }
  if (arrayKeyed[path]) {
    return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ [arrayKeyed[path]]: [], total: 0, source: 'api' }) })
  }
  if (path === '/api/ingest/stats') {
    return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ stats: {} }) })
  }

  return route.fulfill({ status: 200, contentType: 'application/json', body: '{}' })
}

test('BibTeX seed upload imports into the corpus and reports counts', async ({ page }) => {
  processPdfCalls = 0
  importResult = IMPORTED
  await mockLogSocket(page)
  await page.addInitScript(() => {
    window.localStorage.setItem('rag_feeder_token', 'playwright-token')
  })
  await page.route('**/api/**', mockApi)

  await page.goto('/#/workspace')

  const fileInput = page.locator('input[type="file"]').first()
  await expect(fileInput).toBeAttached()

  const importRequest = page.waitForRequest(
    (req) => new URL(req.url()).pathname === '/api/ingest/import-seed' && req.method() === 'POST'
  )
  await fileInput.setInputFiles({
    name: 'references.bib',
    mimeType: 'application/x-bibtex',
    buffer: Buffer.from('@article{a, title={A Work}, author={Doe, Jane}, year={2020}}\n'),
  })
  const importReq = await importRequest

  // The client uploaded the file, detected the BibTeX seed kind, and imported it.
  expect(importReq.postDataJSON()).toMatchObject({ kind: 'bib', filename: 'stored-seed.bib' })

  // Result counts render on the upload item (proves the full round-trip).
  await expect(page.getByText(/Imported 2 works \(1 skipped, 2 added to corpus\)/)).toBeVisible()
  expect(processPdfCalls).toBe(1)
})

// FE-64 (spec D4): the upload list is saved best effort; a full
// localStorage neither fails the upload nor stops the import.
test('a full localStorage does not fail an upload', async ({ page }) => {
  processPdfCalls = 0
  importResult = IMPORTED
  const warnings: string[] = []
  page.on('console', (message) => {
    if (message.type() === 'warning') warnings.push(message.text())
  })
  await mockLogSocket(page)
  await page.addInitScript(() => {
    window.localStorage.setItem('rag_feeder_token', 'playwright-token')
    const real = Storage.prototype.setItem
    Storage.prototype.setItem = function (k: string, v: string) {
      if (String(k).startsWith('rag-feeder:uploads:')) throw new DOMException('full', 'QuotaExceededError')
      return real.call(this, k, v)
    }
  })
  await page.route('**/api/**', mockApi)
  await page.goto('/#/workspace')

  const fileInput = page.locator('input[type="file"]').first()
  await expect(fileInput).toBeAttached()
  await fileInput.setInputFiles({
    name: 'references.bib',
    mimeType: 'application/x-bibtex',
    buffer: Buffer.from('@article{a, title={A Work}, author={Doe, Jane}, year={2020}}\n'),
  })

  const item = page.locator('.upload-item', { hasText: 'references.bib' })
  await expect(item).toContainText('Imported 2 works (1 skipped, 2 added to corpus).')
  await expect(item.locator('.status')).not.toHaveText('failed')
  expect(warnings.filter((text) => text.startsWith('[uploads] could not save the upload list:'))).toHaveLength(1)
})

async function uploadSeed(page: import('@playwright/test').Page) {
  await mockLogSocket(page)
  await page.addInitScript(() => {
    window.localStorage.setItem('rag_feeder_token', 'playwright-token')
  })
  await page.route('**/api/**', mockApi)
  await page.goto('/#/workspace')
  const fileInput = page.locator('input[type="file"]').first()
  await expect(fileInput).toBeAttached()
  await fileInput.setInputFiles({
    name: 'references.json',
    mimeType: 'application/json',
    buffer: Buffer.from('[]'),
  })
}

test('a stopped import shows the counts it saved', async ({ page }) => {
  importResult = {
    added: 380, skipped: 0, corpus_linked: 20, total: 1000, processed: 400,
    stopped: true, error: 'OperationalError: database is locked', errors: [],
  }
  await uploadSeed(page)
  const message = 'Import stopped after 400 of 1000 entries: OperationalError: database is locked (380 added, 20 linked before it).'
  const item = page.locator('.upload-item', { hasText: message })
  await expect(page.getByText(message, { exact: true })).toBeVisible()
  await expect(page.getByText(/Imported \d+ works/)).toHaveCount(0)
  await expect(item.locator('.status')).toHaveText('failed')
})

test('an import that saved nothing shows Import failed', async ({ page }) => {
  importResult = {
    added: 0, skipped: 0, corpus_linked: 0, total: 0, processed: 0,
    stopped: true, error: 'JSONDecodeError: Failed to parse json: Expecting value', errors: [],
  }
  await uploadSeed(page)
  const message = 'Import failed: JSONDecodeError: Failed to parse json: Expecting value'
  const item = page.locator('.upload-item', { hasText: message })
  await expect(page.getByText(message, { exact: true })).toBeVisible()
  await expect(page.getByText(/Imported \d+ works/)).toHaveCount(0)
  await expect(item.locator('.status')).toHaveText('failed')
})

// A seed upload whose file answer settles after a sign-out and a new
// sign-in does not import the old account's file under the new token, and
// the rest of that selection is not uploaded under it either (review, out
// of scope round 1).
test('a seed upload answered after an account change does not import into the next account', async ({ page }) => {
  importResult = IMPORTED
  let release!: () => void
  const uploadGate = new Promise<void>((r) => { release = r })
  let uploadRequests = 0
  const uploadHeld: (() => void)[] = []
  let importGateOn = true
  const importHeld: (() => void)[] = []
  const answeredSeeds: string[] = []
  await mockLogSocket(page)
  await page.addInitScript(() => {
    if (!window.sessionStorage.getItem('booted')) {
      window.sessionStorage.setItem('booted', '1')
      window.localStorage.setItem('rag_feeder_token', 'playwright-token')
    }
  })
  await trackFetches(page)
  await page.route('**/api/**', async (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    const auth = request.headers().authorization || ''
    if (path === '/api/auth/login') {
      return fulfil(route, { token: 'second-token', user: { id: 2, username: 'second', last_corpus_id: 1, is_admin: false } })
    }
    if (path === '/api/auth/me') {
      const second = auth === 'Bearer second-token'
      return fulfil(route, {
        user: second ? { id: 2, username: 'second', last_corpus_id: 1, is_admin: false } : { id: 1, username: 'admin', last_corpus_id: 1, is_admin: true },
        corpora: [{ id: 1, name: 'Local research corpus', role: 'owner', owner_username: 'admin' }],
      })
    }
    if (path === '/api/process_pdf') {
      uploadRequests += 1
      if (uploadRequests === 1) await uploadGate
      else await new Promise<void>((resolve) => { uploadHeld.push(resolve) })
    }
    if (path === '/api/ingest/import-seed' && importGateOn) {
      await new Promise<void>((resolve) => { importHeld.push(resolve) })
    }
    await mockApi(route)
    if (path === '/api/seed/sources') answeredSeeds.push(auth)
  })
  await page.goto('/#/workspace')
  await expect(page.getByTestId('auth-user')).toHaveText('admin')

  await page.locator('input[type="file"]').first().setInputFiles([
    {
      name: 'references.bib',
      mimeType: 'application/x-bibtex',
      buffer: Buffer.from('@article{a, title={A Work}, author={Doe, Jane}, year={2020}}\n'),
    },
    { name: 'more.json', mimeType: 'application/json', buffer: Buffer.from('[]') },
  ])
  await expect.poll(() => uploadRequests).toBe(1)

  await page.getByRole('button', { name: 'Log out' }).click()
  await logIn(page, 'second')
  await expect(page.getByTestId('auth-user')).toHaveText('second')
  await expect.poll(() => answeredSeeds.includes('Bearer second-token')).toBe(true)
  const importCalls = (await fetchStats(page, '/api/ingest/import-seed')).calls
  const upload = await fetchStats(page, '/api/process_pdf')

  release()
  await afterBodyRead(page, '/api/process_pdf', upload.reads)
  expect((await fetchStats(page, '/api/ingest/import-seed')).calls).toBe(importCalls)
  expect((await fetchStats(page, '/api/process_pdf')).calls).toBe(upload.calls)

  importGateOn = false
  for (const resume of importHeld.splice(0)) resume()
  for (const resume of uploadHeld.splice(0)) resume()
})

// FE-65: a corpus switch while a seed upload is in flight stops the
// selection. The upload that settles after the switch does not import into
// the corpus now selected, and the rest of the selection is not uploaded.
test('a seed upload answered after a corpus switch does not import into the next corpus', async ({ page }) => {
  importResult = IMPORTED
  let release!: () => void
  const uploadGate = new Promise<void>((r) => { release = r })
  let uploadRequests = 0
  let corpusId = 1
  let seedsAfterSwitch = 0
  await mockLogSocket(page)
  await page.addInitScript(() => {
    window.localStorage.setItem('rag_feeder_token', 'playwright-token')
  })
  await trackFetches(page)
  await page.route('**/api/**', async (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/auth/me') {
      return fulfil(route, mePayload({
        corpusId,
        corpora: [1, 2].map((id) => ({ id, name: `Research corpus ${id}`, role: 'owner', owner_username: 'admin' })),
      }))
    }
    if (path === '/api/corpora/2/select') {
      corpusId = 2
      return fulfil(route, { selected: 2 })
    }
    if (path === '/api/process_pdf') {
      uploadRequests += 1
      if (uploadRequests === 1) await uploadGate
    }
    await mockApi(route)
    if (path === '/api/seed/sources' && corpusId === 2) seedsAfterSwitch += 1
  })
  await page.goto('/#/workspace')
  await expect(page.getByTestId('auth-user')).toHaveText('admin')

  await page.locator('input[type="file"]').first().setInputFiles([
    {
      name: 'references.bib',
      mimeType: 'application/x-bibtex',
      buffer: Buffer.from('@article{a, title={A Work}, author={Doe, Jane}, year={2020}}\n'),
    },
    { name: 'more.json', mimeType: 'application/json', buffer: Buffer.from('[]') },
  ])
  await expect.poll(() => uploadRequests).toBe(1)

  await page.locator('.header-corpus-picker select').selectOption('2')
  await expect.poll(() => seedsAfterSwitch).toBeGreaterThan(0)
  const importCalls = (await fetchStats(page, '/api/ingest/import-seed')).calls
  const upload = await fetchStats(page, '/api/process_pdf')
  expect(importCalls).toBe(0)
  expect(upload.calls).toBe(1)

  release()
  await afterBodyRead(page, '/api/process_pdf', upload.reads)
  expect((await fetchStats(page, '/api/ingest/import-seed')).calls).toBe(importCalls)
  expect((await fetchStats(page, '/api/process_pdf')).calls).toBe(upload.calls)
  expect(uploadRequests).toBe(1)
})

// An import that already started in corpus 1 reports its result on its row,
// also after corpus 1 → 2 → 1 while it ran (the row is back on screen).
test('an import that settles after switching away and back shows its result', async ({ page }) => {
  importResult = IMPORTED
  let release!: () => void
  const importGate = new Promise<void>((r) => { release = r })
  let corpusId = 1
  await mockLogSocket(page)
  await page.addInitScript(() => {
    window.localStorage.setItem('rag_feeder_token', 'playwright-token')
  })
  await trackFetches(page)
  await page.route('**/api/**', async (route) => {
    const path = new URL(route.request().url()).pathname
    if (path === '/api/auth/me') {
      return fulfil(route, mePayload({
        corpusId,
        corpora: [1, 2].map((id) => ({ id, name: `Research corpus ${id}`, role: 'owner', owner_username: 'admin' })),
      }))
    }
    const select = path.match(/^\/api\/corpora\/(\d+)\/select$/)
    if (select) {
      corpusId = Number(select[1])
      return fulfil(route, { selected: corpusId })
    }
    if (path === '/api/ingest/import-seed') await importGate
    await mockApi(route)
  })
  await page.goto('/#/workspace')
  await expect(page.getByTestId('auth-user')).toHaveText('admin')

  await page.locator('input[type="file"]').first().setInputFiles([{
    name: 'references.bib',
    mimeType: 'application/x-bibtex',
    buffer: Buffer.from('@article{a, title={A Work}, author={Doe, Jane}, year={2020}}\n'),
  }])
  await expect.poll(async () => (await fetchStats(page, '/api/ingest/import-seed')).calls).toBe(1)

  const picker = page.locator('.header-corpus-picker select')
  for (const target of ['2', '1']) {
    const me = (await fetchStats(page, '/api/auth/me')).reads
    await picker.selectOption(target)
    await afterBodyRead(page, '/api/auth/me', me)
  }
  await expect(page.getByText('references.bib')).toBeVisible()

  const imports = (await fetchStats(page, '/api/ingest/import-seed')).reads
  release()
  await afterBodyRead(page, '/api/ingest/import-seed', imports)
  await expect(page.getByText(/Imported 2 works \(1 skipped, 2 added to corpus\)/)).toBeVisible()
  await expect(page.getByText('Importing seed…')).toBeHidden()
})

// FE-65b, FE-68 (phase 9 D4): the import and the extraction carry the corpus
// they started in; saved upload rows belong to one user and one corpus.
// FE-73 (spec D8): each Extract click is an attempt with an id; the routed
// server below is idempotent per id, answers with a boot id, and serves the
// attempt status endpoint.
const EXTRACT_POST = /^\/api\/extract-bibliography\/(?!attempts\/)/
const STATUS = /^\/api\/extract-bibliography\/attempts\//
const PDF = { name: 'paper.pdf', mimeType: 'application/pdf', buffer: Buffer.from('%PDF-1.4\n%%EOF\n') }
const BIB = {
  name: 'references.bib',
  mimeType: 'application/x-bibtex',
  buffer: Buffer.from('@article{a, title={A Work}, author={Doe, Jane}, year={2020}}\n'),
}
const USERS: Record<string, { id: number; username: string }> = {
  'alice-token': { id: 11, username: 'alice' },
  'bob-token': { id: 12, username: 'bob' },
}
const UNKNOWN = 'Outcome unknown — check the seed list'
// Alice's entry for the stored paper in corpus 1 (or 2).
const KEY = (corpus = 1) => `11:${corpus}:stored-paper.pdf`
const A_KEY = 'rag-feeder:uploads:11:1'
const B_KEY = 'rag-feeder:uploads:11:2'

type Held = { release: () => void; seq: number }
// One extraction POST. `abort: 'request'` loses the request (nothing
// started); `status` answers that error instead of the routed server; else
// the routed server accepts the attempt first and then, after `gate`,
// answers it (`body` overrides the 202 body) or loses the reply
// (`abort: 'reply'`: the run exists). `abortAll` loses every request that
// has no step.
type ExtractStep = { gate?: Promise<void>; abort?: 'request' | 'reply'; status?: number; body?: unknown }
type StatusStep = { gate?: Promise<void>; body?: unknown; status?: number }
type ExtractBody = { corpusId?: number; attemptId?: string; expectedBootId?: string }

async function bootCorpora(page: import('@playwright/test').Page, { clock = false } = {}) {
  const state = {
    corpusId: 1,
    bootId: 'boot-1',
    uploadGate: null as Promise<void> | null,
    importBodies: [] as unknown[],
    extractBodies: [] as ExtractBody[],
    // Per extraction POST, in order; once empty, the routed server answers.
    extractSteps: [] as ExtractStep[],
    abortAll: false,
    // Appended to stored upload names (a name the server keeps as is).
    storedSuffix: '',
    statusSteps: [] as StatusStep[],
    statusCalls: [] as string[],
    // The routed server's attempts: id -> queued | running | success | failed.
    runs: new Map<string, string>(),
    socket: null as import('@playwright/test').WebSocketRoute | null,
    connects: 0,
    meGateOn: false,
    heldMe: [] as Held[],
  }
  if (clock) await page.clock.install()
  await mockLogSocket(page, (ws) => {
    state.socket = ws
    state.connects += 1
  })
  await page.addInitScript(() => {
    if (!window.sessionStorage.getItem('booted')) {
      window.sessionStorage.setItem('booted', '1')
      window.localStorage.setItem('rag_feeder_token', 'alice-token')
    }
    // `window.__dtFailKey`: writes to that key throw (a full storage).
    const real = Storage.prototype.setItem
    Storage.prototype.setItem = function (k: string, v: string) {
      if (k === (window as any).__dtFailKey) throw new DOMException('full', 'QuotaExceededError')
      return real.call(this, k, v)
    }
  })
  await trackFetches(page)
  await page.route('**/api/**', async (route) => {
    const request = route.request()
    const path = new URL(request.url()).pathname
    const token = (request.headers().authorization || '').replace(/^Bearer /, '')
    if (path === '/api/auth/login') {
      const username = String(request.postDataJSON()?.username || '')
      const [nextToken, user] = Object.entries(USERS).find(([, u]) => u.username === username)!
      return fulfil(route, { token: nextToken, user: { ...user, last_corpus_id: state.corpusId, is_admin: false } })
    }
    if (path === '/api/auth/me') {
      const seq = Number(request.headers()[FETCH_SEQ_HEADER] || 0)
      if (state.meGateOn) await new Promise<void>((release) => { state.heldMe.push({ release, seq }) })
      const user = USERS[token] || USERS['alice-token']
      return fulfil(route, {
        ...mePayload({
          id: user.id,
          username: user.username,
          admin: false,
          corpusId: state.corpusId,
          corpora: [1, 2].map((id) => ({ id, name: `Research corpus ${id}`, role: 'owner', owner_username: user.username })),
        }),
        boot_id: state.bootId,
      })
    }
    const select = path.match(/^\/api\/corpora\/(\d+)\/select$/)
    if (select) {
      state.corpusId = Number(select[1])
      return fulfil(route, { selected: state.corpusId })
    }
    if (path === '/api/process_pdf') {
      if (state.uploadGate) await state.uploadGate
      const name = (request.postDataBuffer()?.toString('latin1').match(/filename="([^"]+)"/) || [])[1] || 'upload'
      return fulfil(route, { message: 'File uploaded successfully.', filename: `stored-${name}${state.storedSuffix}` })
    }
    if (path === '/api/ingest/import-seed') {
      state.importBodies.push(request.postDataJSON())
    }
    if (STATUS.test(path)) {
      const attemptId = decodeURIComponent(path.split('/').pop() || '')
      state.statusCalls.push(attemptId)
      const step = state.statusSteps.shift()
      if (step?.gate) await step.gate
      if (step?.status) return fulfil(route, step.body ?? { error: 'Bad gateway' }, step.status)
      return fulfil(route, step?.body ?? { state: state.runs.get(attemptId) ?? 'unknown', boot_id: state.bootId })
    }
    if (EXTRACT_POST.test(path) && request.method() === 'POST') {
      const body = (request.postDataJSON() || {}) as ExtractBody
      state.extractBodies.push(body)
      const step = state.extractSteps.shift()
      if (step?.abort === 'request' || (!step && state.abortAll)) {
        if (step?.gate) await step.gate
        return route.abort()
      }
      if (step?.status !== undefined) {
        if (step.gate) await step.gate
        return fulfil(route, step.body ?? { error: 'Refused' }, step.status)
      }
      if (body.expectedBootId !== undefined && body.expectedBootId !== state.bootId) {
        return fulfil(route, { error: 'Server restarted', code: 'boot_changed', boot_id: state.bootId }, 412)
      }
      const attemptId = String(body.attemptId)
      if (!state.runs.has(attemptId)) state.runs.set(attemptId, 'queued')
      if (step?.gate) await step.gate
      if (step?.abort === 'reply') return route.abort()
      return fulfil(route, step?.body ?? { attempt_id: attemptId, state: state.runs.get(attemptId) ?? 'unknown', boot_id: state.bootId }, 202)
    }
    return mockApi(route)
  })
  await page.goto('/#/workspace')
  await expect(page.getByTestId('auth-user')).toHaveText('alice')
  return state
}

type BootedCorpora = Awaited<ReturnType<typeof bootCorpora>>

const picker = (page: import('@playwright/test').Page) => page.locator('.header-corpus-picker select')
const uploadRow = (page: import('@playwright/test').Page, name: string) => page.locator('.upload-item', { hasText: name })
const extractButton = (page: import('@playwright/test').Page, name = 'paper.pdf') =>
  uploadRow(page, name).getByRole('button', { name: 'Extract' })
const rowStatus = (page: import('@playwright/test').Page, name = 'paper.pdf') => uploadRow(page, name).locator('.status')

// Saves the switch to `target` and holds its /me (the first /me the app
// sent after reading the select's answer) at the gate: not committed yet.
async function saveSwitch(page: import('@playwright/test').Page, state: BootedCorpora, target: string) {
  state.meGateOn = true
  const selectPath = `/api/corpora/${target}/select`
  const selectReads = (await fetchStats(page, selectPath)).reads
  await picker(page).selectOption(target)
  await afterBodyRead(page, selectPath, selectReads)
  const seq = await page.evaluate((path) => (window as any).__dtFetch.firstCallAfterRead(path, '/api/auth/me'), selectPath)
  expect(seq).not.toBeNull()
  await expect.poll(() => state.heldMe.some((held) => held.seq === seq)).toBe(true)
  return seq as number
}

// Releases the switch's own /me and checkpoints on its read: the workspace
// reset runs synchronously after it. Then lifts the gate for any other /me.
async function commitSwitch(page: import('@playwright/test').Page, state: BootedCorpora, seq: number) {
  const meReads = (await fetchStats(page, '/api/auth/me')).reads
  const own = state.heldMe.find((held) => held.seq === seq)!
  state.heldMe.splice(state.heldMe.indexOf(own), 1)
  own.release()
  await afterBodyRead(page, '/api/auth/me', meReads)
  state.meGateOn = false
  for (const held of state.heldMe.splice(0)) held.release()
}

async function switchAndCommit(page: import('@playwright/test').Page, state: BootedCorpora, target: string) {
  await commitSwitch(page, state, await saveSwitch(page, state, target))
}

async function uploadPdfRow(page: import('@playwright/test').Page, file = PDF) {
  await page.locator('input[type="file"]').first().setInputFiles(file)
  await expect(uploadRow(page, file.name)).toContainText('Uploaded')
}

function deferred() {
  let resolve!: () => void
  const promise = new Promise<void>((r) => { resolve = r })
  return { promise, resolve }
}

type Entry = {
  attemptId: string; bootId: string; clickBootId: string; status: string; message: string; resolved: boolean
  startedAt: number; deadlineAt: number; retryDueAt: number; retries: number; retryPending: boolean
  statusRechecks: number; statusDueAt: number; statusRecheckPending: boolean
} | null
const entryOf = (page: import('@playwright/test').Page, key: string): Promise<Entry> =>
  page.evaluate((k) => (window as any).__dtExtraction.entry(k), key)
const applyStatus = (page: import('@playwright/test').Page, key: string, reply: unknown) =>
  page.evaluate(([k, r]) => (window as any).__dtExtraction.applyStatus(k, r), [key, reply] as const)
const savedRows = (page: import('@playwright/test').Page, key: string) =>
  page.evaluate((k) => window.localStorage.getItem(k), key)

// An attempt's structured event, as the server sends it (the routed server's
// run state follows it).
function sendFrame(state: BootedCorpora, extra: Record<string, unknown>) {
  const attemptId = extra.attempt_id as string | undefined
  if (attemptId && state.runs.has(attemptId)) {
    state.runs.set(attemptId, extra.event === 'started' ? 'running' : String(extra.status))
  }
  state.socket!.send(JSON.stringify({ kind: 'extraction', corpus_id: 1, base_name: 'stored-paper', filename: 'stored-paper.pdf', ...extra }))
}

// Clicks Extract and returns the attempt id of the POST it sent.
async function clickExtract(page: import('@playwright/test').Page, state: BootedCorpora, name = 'paper.pdf') {
  const before = state.extractBodies.length
  await extractButton(page, name).click()
  await expect.poll(() => state.extractBodies.length).toBe(before + 1)
  return String(state.extractBodies[before].attemptId)
}

// Settles the replies of every POST sent so far.
async function settleExtractReplies(page: import('@playwright/test').Page) {
  await settleReads(page, EXTRACT_POST)
}

// Fast-forwards the page clock until the entry's scheduled retry has fired.
// Returns the POST body reads before the retry (for `afterBodyRead`).
async function fireRetry(page: import('@playwright/test').Page, key: string) {
  await expect.poll(async () => (await entryOf(page, key))?.retryPending).toBe(true)
  const reads = (await fetchStats(page, EXTRACT_POST)).reads
  await page.clock.fastForward(30_000)
  return reads
}

test('an import started before a saved switch keeps its corpus', async ({ page }) => {
  const upload = deferred()
  const state = await bootCorpora(page)
  state.uploadGate = upload.promise
  await page.locator('input[type="file"]').first().setInputFiles(BIB)
  await expect.poll(async () => (await fetchStats(page, '/api/process_pdf')).calls).toBe(1)
  const seq = await saveSwitch(page, state, '2')
  upload.resolve()
  await expect.poll(() => state.importBodies.length).toBe(1)
  expect(state.importBodies[0]).toMatchObject({ filename: 'stored-references.bib', kind: 'bib', corpusId: 1 })
  await commitSwitch(page, state, seq)
})

test('an extraction clicked before the commit keeps its corpus', async ({ page }) => {
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  const seq = await saveSwitch(page, state, '2')
  await extractButton(page).click()
  await expect.poll(() => state.extractBodies.length).toBe(1)
  expect(state.extractBodies[0]).toEqual({ corpusId: 1, attemptId: expect.stringMatching(/^[A-Za-z0-9_-]{8,64}$/) })
  await commitSwitch(page, state, seq)
})

test('a late extraction reply after the commit does not show in the new corpus', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise })
  const seq = await saveSwitch(page, state, '2')
  await extractButton(page).click()
  await expect.poll(() => state.extractBodies.length).toBe(1)
  await commitSwitch(page, state, seq)

  const eReads = (await fetchStats(page, EXTRACT_POST)).reads
  reply.resolve()
  await afterBodyRead(page, EXTRACT_POST, eReads)
  await expect(page.locator('.extract-progress')).toHaveCount(0)
  await expect(uploadRow(page, 'paper.pdf')).toHaveCount(0)
})

test('a late extraction failure does not clear the new corpus progress', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise, status: 500, body: { error: 'Failed to start bibliography extraction' } })
  const seq = await saveSwitch(page, state, '2')
  await extractButton(page).click()
  await expect.poll(() => state.extractBodies.length).toBe(1)
  await commitSwitch(page, state, seq)

  const second = { ...PDF, name: 'second.pdf' }
  await uploadPdfRow(page, second)
  const attemptId = await clickExtract(page, state, 'second.pdf')
  state.socket!.send(JSON.stringify({ kind: 'extraction', event: 'started', corpus_id: 2, base_name: 'stored-second', filename: 'stored-second.pdf', attempt_id: attemptId }))
  await expect(page.locator('.extract-progress')).toBeVisible()

  const eReads = (await fetchStats(page, EXTRACT_POST)).reads
  reply.resolve()
  await afterBodyRead(page, EXTRACT_POST, eReads)
  await expect(page.locator('.extract-progress')).toBeVisible()
})

test("a saved upload row is not shown to the next user of the browser", async ({ page }) => {
  await bootCorpora(page)
  await uploadPdfRow(page)
  await page.getByRole('button', { name: 'Log out' }).click()
  await logIn(page, 'bob')
  await expect(page.getByTestId('auth-user')).toHaveText('bob')
  await settleReads(page, '/api/seed/sources')
  await expect(uploadRow(page, 'paper.pdf')).toHaveCount(0)
})

test('a row saved under the legacy corpus-only key is ignored', async ({ page }) => {
  await bootCorpora(page)
  await page.evaluate(() => {
    window.localStorage.setItem('rag-feeder:uploads:1', JSON.stringify([
      { id: 'legacy', name: 'legacy.pdf', size: 10, status: 'uploaded', backendFilename: 'stored-legacy.pdf', message: 'Uploaded' },
    ]))
  })
  await page.reload()
  await expect(page.getByTestId('auth-user')).toHaveText('alice')
  await settleReads(page, '/api/seed/sources')
  await expect(uploadRow(page, 'legacy.pdf')).toHaveCount(0)
})

// The submission is live in the session: the row is busy after A→B→A, but
// the saved row never holds the transient message.
test('a pending submission is busy after A→B→A and is saved without its message', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise })
  await extractButton(page).click()
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Submitting extraction request...')
  await switchAndCommit(page, state, '2')
  await switchAndCommit(page, state, '1')
  await expect(rowStatus(page)).toHaveText('extracting')
  await expect(extractButton(page)).toBeDisabled()
  expect(await savedRows(page, A_KEY)).not.toContain('Submitting extraction request...')
  reply.resolve()
})

test('a reply released in B lands on A: busy after A→B→A, one run', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise })
  const attemptId = await clickExtract(page, state)
  await switchAndCommit(page, state, '2')
  const reads = (await fetchStats(page, EXTRACT_POST)).reads
  reply.resolve()
  await afterBodyRead(page, EXTRACT_POST, reads)
  expect((await entryOf(page, KEY()))?.status).toBe('queued')
  // The run starts while B is shown.
  sendFrame(state, { event: 'started', attempt_id: attemptId })
  await expect.poll(async () => (await entryOf(page, KEY()))?.status).toBe('extracting')
  await switchAndCommit(page, state, '1')
  await expect(rowStatus(page)).toHaveText('extracting')
  await expect(extractButton(page)).toBeDisabled()
  expect(state.extractBodies).toHaveLength(1)
  expect(state.runs.size).toBe(1)
})

test('a POST held across A→B→A and a reconnect sends no status GET until its 202, then one', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise })
  await clickExtract(page, state)
  await switchAndCommit(page, state, '2')
  await switchAndCommit(page, state, '1')
  await expect(rowStatus(page)).toHaveText('extracting')
  await expect(extractButton(page)).toBeDisabled()
  state.socket!.close({ code: 4000, reason: 'transient' })
  await expect.poll(() => state.connects, { timeout: 8000 }).toBe(2)
  // Checkpoint: a frame on the new socket is handled after its onopen ran.
  state.socket!.send(JSON.stringify({ kind: 'extraction', event: 'started', corpus_id: 1, base_name: 'stored-checkpoint', filename: 'stored-checkpoint.pdf' }))
  await expect(page.locator('.extract-progress')).toBeVisible()
  expect((await fetchStats(page, STATUS)).calls).toBe(0)
  expect((await entryOf(page, KEY()))?.resolved).toBe(false)

  state.statusSteps.push({ body: { state: 'failed', boot_id: 'boot-1' } })
  const reads = (await fetchStats(page, EXTRACT_POST)).reads
  reply.resolve()
  await afterBodyRead(page, EXTRACT_POST, reads)
  await settleReads(page, STATUS)
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extraction failed')
  await expect(rowStatus(page)).toHaveText('failed')
  expect(state.statusCalls).toHaveLength(1)
})

test('a status reply for an unresolved entry changes nothing; for a resolved one, unknown gives outcome unknown', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise })
  await clickExtract(page, state)
  await applyStatus(page, KEY(), { state: 'unknown', boot_id: 'boot-1' })
  await applyStatus(page, KEY(), { state: 'failed', boot_id: 'boot-1' })
  expect(await entryOf(page, KEY())).toMatchObject({ status: 'extracting', resolved: false })
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Submitting extraction request...')

  reply.resolve()
  await settleExtractReplies(page)
  expect(await entryOf(page, KEY())).toMatchObject({ status: 'queued', resolved: true, bootId: 'boot-1' })
  await applyStatus(page, KEY(), { state: 'unknown', boot_id: 'boot-1' })
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  await expect(extractButton(page)).toBeEnabled()
})

for (const [label, step] of [
  ['an aborted POST', { abort: 'reply' }],
  ['a 408', { status: 408, body: { error: 'Request timeout' } }],
  ['a 502', { status: 502, body: { error: 'Bad gateway' } }],
] as [string, ExtractStep][]) {
  test(`${label} is retried with the same attempt id; one run`, async ({ page }) => {
    const state = await bootCorpora(page, { clock: true })
    await uploadPdfRow(page)
    state.extractSteps.push(step)
    const attemptId = await clickExtract(page, state)
    const reads = await fireRetry(page, KEY())
    await expect.poll(() => state.extractBodies.length).toBe(2)
    expect(state.extractBodies[1]).toEqual({ corpusId: 1, attemptId, expectedBootId: 'boot-1' })
    await afterBodyRead(page, EXTRACT_POST, reads)
    await expect(rowStatus(page)).toHaveText('queued')
    expect(await entryOf(page, KEY())).toMatchObject({ resolved: true, retryPending: false })
    expect([...state.runs.keys()]).toEqual([attemptId])
  })
}

test('a scheduled retry is cancelled by the attempt\'s done event', async ({ page }) => {
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  state.extractSteps.push({ abort: 'reply' })
  const attemptId = await clickExtract(page, state)
  await expect.poll(async () => (await entryOf(page, KEY()))?.retryPending).toBe(true)
  sendFrame(state, { event: 'done', status: 'failed', attempt_id: attemptId })
  await expect(rowStatus(page)).toHaveText('failed')
  expect((await entryOf(page, KEY()))?.retryPending).toBe(false)
  await page.clock.fastForward(60_000)
  expect((await fetchStats(page, EXTRACT_POST)).calls).toBe(1)
})

test('a scheduled retry is cancelled by sign-out', async ({ page }) => {
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  state.extractSteps.push({ abort: 'reply' })
  await clickExtract(page, state)
  await expect.poll(async () => (await entryOf(page, KEY()))?.retryPending).toBe(true)
  await page.getByRole('button', { name: 'Log out' }).click()
  await expect(page.getByTestId('login-form')).toBeVisible()
  expect(await entryOf(page, KEY())).toBeNull()
  await page.clock.fastForward(60_000)
  expect((await fetchStats(page, EXTRACT_POST)).calls).toBe(1)
})

test('a retry answered 412 boot_changed: outcome unknown, no more POSTs, no status GET', async ({ page }) => {
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  // The run is accepted, its reply lost.
  state.extractSteps.push({ abort: 'reply' })
  const attemptId = await clickExtract(page, state)
  expect([...state.runs.keys()]).toEqual([attemptId])
  // The server restarts before the retry: the run and the map are gone.
  state.bootId = 'boot-2'
  state.runs.clear()
  await fireRetry(page, KEY())
  await expect.poll(() => state.extractBodies.length).toBe(2)
  expect(state.extractBodies[1]).toEqual({ corpusId: 1, attemptId, expectedBootId: 'boot-1' })
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  await expect(extractButton(page)).toBeEnabled()
  await page.clock.fastForward(60_000)
  expect((await fetchStats(page, EXTRACT_POST)).calls).toBe(2)
  expect((await fetchStats(page, STATUS)).calls).toBe(0)
  expect(state.runs.size).toBe(0)
})

const pageNow = (page: import('@playwright/test').Page) => page.evaluate(() => Date.now())
// Every POST sent so far has failed and been handled (each failure counts one
// toward the entry's retries, whether or not a retry is still scheduled).
async function failuresHandled(page: import('@playwright/test').Page) {
  await expect.poll(async () =>
    (await entryOf(page, KEY()))?.retries === (await fetchStats(page, EXTRACT_POST)).calls
  ).toBe(true)
}

// With the page clock paused, nothing moves unless the test runs it, so a
// retry is sent exactly at its due time (the request is made synchronously
// inside the timer).
test('retries go out after exactly 2 s, 5 s, 10 s, then every 30 s; at ten minutes the row is outcome unknown', async ({ page }) => {
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  state.abortAll = true
  await page.clock.pauseAt((await pageNow(page)) + 1000)
  const attemptId = await clickExtract(page, state)
  await failuresHandled(page)
  const { startedAt, deadlineAt } = (await entryOf(page, KEY()))!
  expect(await pageNow(page)).toBe(startedAt)
  expect(deadlineAt - startedAt).toBe(600_000)
  const posts = async () => (await fetchStats(page, EXTRACT_POST)).calls
  for (const delay of [2_000, 5_000, 10_000, 30_000, 30_000]) {
    const before = await posts()
    await page.clock.runFor(delay - 1)
    expect(await posts()).toBe(before)
    await page.clock.runFor(1)
    expect(await posts()).toBe(before + 1)
    await failuresHandled(page)
  }
  // The remaining 30 s retries, one at a time, until none fits before the
  // deadline.
  for (;;) {
    const entry = (await entryOf(page, KEY()))!
    if (!entry.retryPending) break
    expect(entry.retryDueAt - (await pageNow(page))).toBe(30_000)
    await page.clock.runFor(30_000)
    await failuresHandled(page)
  }
  // The deadline is absolute: outcome unknown at ten minutes exactly.
  await page.clock.runFor(deadlineAt - (await pageNow(page)) - 1)
  expect((await entryOf(page, KEY()))?.status).toBe('extracting')
  await page.clock.runFor(1)
  expect((await entryOf(page, KEY()))?.status).toBe('unknown')
  const sent = await posts()
  expect(new Set(state.extractBodies.map((body) => body.attemptId))).toEqual(new Set([attemptId]))
  await page.clock.runFor(60_000)
  expect(await posts()).toBe(sent)
  expect((await fetchStats(page, STATUS)).calls).toBe(0)
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  await expect(extractButton(page)).toBeEnabled()
})

test('a retry in flight at the ten-minute deadline: outcome unknown at once, its late 202 is ignored', async ({ page }) => {
  const held = deferred()
  const never = deferred()
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  state.abortAll = true
  // The first POST hangs until the client's 8 s timeout, which shifts the
  // retries (P+10 s, +15 s, +25 s, then every 30 s) so that one is sent at
  // P+595 s, inside the client's timeout when the deadline passes.
  state.extractSteps.push({ gate: never.promise, abort: 'request' })
  await page.clock.pauseAt((await pageNow(page)) + 1000)
  await clickExtract(page, state)
  await page.clock.runFor(8_000)
  for (;;) {
    await failuresHandled(page)
    const entry = (await entryOf(page, KEY()))!
    expect(entry.retryPending).toBe(true)
    const last = entry.retryDueAt > entry.deadlineAt - 8_000
    if (last) state.extractSteps.push({ gate: held.promise })
    const before = (await fetchStats(page, EXTRACT_POST)).calls
    await page.clock.runFor(entry.retryDueAt - (await pageNow(page)))
    expect((await fetchStats(page, EXTRACT_POST)).calls).toBe(before + 1)
    if (last) break
  }
  const { deadlineAt } = (await entryOf(page, KEY()))!
  await page.clock.runFor(deadlineAt - (await pageNow(page)))
  expect((await entryOf(page, KEY()))?.status).toBe('unknown')
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  await expect(extractButton(page)).toBeEnabled()
  await page.clock.resume()
  const reads = (await fetchStats(page, EXTRACT_POST)).reads
  held.resolve()
  await afterBodyRead(page, EXTRACT_POST, reads)
  expect((await entryOf(page, KEY()))?.status).toBe('unknown')
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
})

for (const [label, reply, outcome] of [
  ['running keeps the row busy', { state: 'running', boot_id: 'boot-1' }, 'busy'],
  ['unknown gives outcome unknown', { state: 'unknown', boot_id: 'boot-1' }, 'unknown'],
] as [string, unknown, string][]) {
  test(`a 403 on a retry is reconciled through one status GET: ${label}`, async ({ page }) => {
    const state = await bootCorpora(page, { clock: true })
    await uploadPdfRow(page)
    state.extractSteps.push({ abort: 'reply' }, { status: 403, body: { error: 'Only corpus owners or editors can change corpus data' } })
    state.statusSteps.push({ body: reply })
    await clickExtract(page, state)
    await fireRetry(page, KEY())
    await expect.poll(() => state.statusCalls.length).toBe(1)
    await settleReads(page, STATUS)
    if (outcome === 'busy') {
      await expect(rowStatus(page)).toHaveText('extracting')
      await expect(extractButton(page)).toBeDisabled()
    } else {
      await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
      await expect(extractButton(page)).toBeEnabled()
    }
    await page.clock.fastForward(60_000)
    expect((await fetchStats(page, EXTRACT_POST)).calls).toBe(2)
    expect((await fetchStats(page, STATUS)).calls).toBe(1)
  })
}

test('a lost first reply and a switch whose /me has a new boot id: the retry sends the click-time boot id and gets 412', async ({ page }) => {
  const lost = deferred()
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  // Accepted at once; its reply is held, then lost.
  state.extractSteps.push({ gate: lost.promise, abort: 'reply' })
  const attemptId = await clickExtract(page, state)
  await expect.poll(() => [...state.runs.keys()]).toEqual([attemptId])
  expect((await entryOf(page, KEY()))?.clickBootId).toBe('boot-1')
  // The server restarts (the run dies with it); the switch's /me already
  // carries the new boot id.
  state.bootId = 'boot-2'
  state.runs.clear()
  await switchAndCommit(page, state, '2')
  lost.resolve()
  await fireRetry(page, KEY())
  await expect.poll(() => state.extractBodies.length).toBe(2)
  expect(state.extractBodies[1]).toEqual({ corpusId: 1, attemptId, expectedBootId: 'boot-1' })
  await expect.poll(async () => (await entryOf(page, KEY()))?.status).toBe('unknown')
  expect(state.runs.size).toBe(0)
  await switchAndCommit(page, state, '1')
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
})

test('a late done after A→B→A replaces outcome unknown; the saved row never holds the message', async ({ page }) => {
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  const attemptId = await clickExtract(page, state)
  await settleExtractReplies(page)
  await applyStatus(page, KEY(), { state: 'unknown', boot_id: 'boot-1' })
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  expect(await savedRows(page, A_KEY)).not.toContain('Outcome unknown')
  await switchAndCommit(page, state, '2')
  await switchAndCommit(page, state, '1')
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  expect(await savedRows(page, A_KEY)).not.toContain('Outcome unknown')
  sendFrame(state, { event: 'done', status: 'failed', attempt_id: attemptId })
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extraction failed')
  await expect(rowStatus(page)).toHaveText('failed')
  const saved = await savedRows(page, A_KEY)
  expect(saved).not.toContain('Outcome unknown')
  expect(JSON.parse(saved!)).toEqual([expect.objectContaining({ backendFilename: 'stored-paper.pdf', status: 'failed', message: 'Extraction failed' })])
})

test('a terminal state beats a status reply held past the done event', async ({ page }) => {
  const held = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  const attemptId = await clickExtract(page, state)
  await settleExtractReplies(page)
  state.statusSteps.push({ gate: held.promise, body: { state: 'running', boot_id: 'boot-1' } })
  await switchAndCommit(page, state, '2')
  await switchAndCommit(page, state, '1')
  await expect.poll(() => state.statusCalls.length).toBe(1)
  sendFrame(state, { event: 'done', status: 'failed', attempt_id: attemptId })
  await expect(rowStatus(page)).toHaveText('failed')
  const reads = (await fetchStats(page, STATUS)).reads
  held.resolve()
  await afterBodyRead(page, STATUS, reads)
  await expect(rowStatus(page)).toHaveText('failed')
  await expect(extractButton(page)).toBeEnabled()
})

test('a done before its 202 keeps the terminal state', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise })
  const attemptId = await clickExtract(page, state)
  state.runs.set(attemptId, 'queued')
  sendFrame(state, { event: 'done', status: 'failed', attempt_id: attemptId })
  await expect(rowStatus(page)).toHaveText('failed')
  reply.resolve()
  await settleExtractReplies(page)
  await expect(rowStatus(page)).toHaveText('failed')
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extraction failed')
})

for (const [label, serverState, shown] of [
  ['failed shows Extraction failed', 'failed', 'Extraction failed'],
  ['success shows Extraction complete', 'success', 'Extraction complete'],
  ['unknown shows outcome unknown', 'unknown', UNKNOWN],
] as [string, string, string][]) {
  test(`with A's done missed, returning to A checks the status once: ${label}; B's saved rows are untouched`, async ({ page }) => {
    const state = await bootCorpora(page)
    await switchAndCommit(page, state, '2')
    await uploadPdfRow(page)
    const bSaved = await savedRows(page, B_KEY)
    expect(bSaved).toContain('stored-paper.pdf')
    await switchAndCommit(page, state, '1')
    await uploadPdfRow(page)
    const attemptId = await clickExtract(page, state)
    await settleExtractReplies(page)
    await switchAndCommit(page, state, '2')
    // The run ends while B is shown, and its done event is missed.
    if (serverState === 'unknown') state.runs.delete(attemptId)
    else state.runs.set(attemptId, serverState)
    expect(await savedRows(page, B_KEY)).toBe(bSaved)
    await switchAndCommit(page, state, '1')
    await expect.poll(() => state.statusCalls).toEqual([attemptId])
    await expect(uploadRow(page, 'paper.pdf')).toContainText(shown)
    if (serverState !== 'unknown') {
      const status = serverState === 'success' ? 'extracted' : 'failed'
      expect(JSON.parse((await savedRows(page, A_KEY))!)).toEqual([
        expect.objectContaining({ backendFilename: 'stored-paper.pdf', status, message: shown }),
      ])
    }
    await switchAndCommit(page, state, '2')
    expect(await savedRows(page, B_KEY)).toBe(bSaved)
    expect(state.statusCalls).toEqual([attemptId])
  })
}

test("attempt 1's replies and events leave attempt 2's row alone; a foreign started changes nothing", async ({ page }) => {
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  const first = await clickExtract(page, state)
  await settleExtractReplies(page)
  sendFrame(state, { event: 'done', status: 'failed', attempt_id: first })
  await expect(rowStatus(page)).toHaveText('failed')

  const second = await clickExtract(page, state)
  expect(second).not.toBe(first)
  await settleExtractReplies(page)
  sendFrame(state, { event: 'started', attempt_id: second })
  await expect(rowStatus(page)).toHaveText('extracting')

  sendFrame(state, { event: 'done', status: 'success', attempt_id: first })
  sendFrame(state, { event: 'started', attempt_id: 'foreign-attempt-0001' })
  sendFrame(state, { event: 'done', status: 'failed', attempt_id: 'foreign-attempt-0001' })
  await applyStatus(page, KEY(), { attempt_id: first, state: 'success', boot_id: 'boot-1' })
  // A checkpoint frame of the current attempt: every frame before it was handled.
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extracting bibliography')
  expect(await entryOf(page, KEY())).toMatchObject({ attemptId: second, status: 'extracting' })

  // A row this tab never extracted: a foreign started changes nothing.
  const other = { ...PDF, name: 'other.pdf' }
  await uploadPdfRow(page, other)
  state.socket!.send(JSON.stringify({ kind: 'extraction', event: 'started', corpus_id: 1, base_name: 'stored-other', filename: 'stored-other.pdf', attempt_id: 'foreign-attempt-0002' }))
  sendFrame(state, { event: 'done', status: 'failed', attempt_id: second })
  await expect(rowStatus(page)).toHaveText('failed')
  await expect(uploadRow(page, 'other.pdf')).toContainText('Uploaded')
  await expect(rowStatus(page, 'other.pdf')).toHaveCount(0)
})

test("A's done does not touch B's row of the same name, and a text done line changes no status", async ({ page }) => {
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  const aAttempt = await clickExtract(page, state)
  await settleExtractReplies(page)
  await switchAndCommit(page, state, '2')
  await uploadPdfRow(page)
  const bAttempt = await clickExtract(page, state)
  await settleExtractReplies(page)
  state.socket!.send(JSON.stringify({ kind: 'extraction', event: 'started', corpus_id: 2, base_name: 'stored-paper', filename: 'stored-paper.pdf', attempt_id: bAttempt }))
  await expect(rowStatus(page)).toHaveText('extracting')
  await expect(page.locator('.extract-progress')).toBeVisible()
  const bSaved = await savedRows(page, B_KEY)

  sendFrame(state, { event: 'done', status: 'success', attempt_id: aAttempt })
  await expect.poll(async () => (await entryOf(page, KEY(1)))?.status).toBe('extracted')
  state.socket!.send('[2026-01-01T00:00:00.000Z] [extract-status][corpus=2][base=stored-paper][file=stored-paper.pdf] done status=failed')
  // The text line ends the progress card, never the row.
  await expect(page.locator('.extract-progress')).toHaveCount(0)
  await expect(rowStatus(page)).toHaveText('extracting')
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extracting bibliography')
  expect(await savedRows(page, B_KEY)).toBe(bSaved)
})

test('a reconnect alone runs the status check of an acknowledged attempt', async ({ page }) => {
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  const attemptId = await clickExtract(page, state)
  await settleExtractReplies(page)
  expect(await entryOf(page, KEY())).toMatchObject({ status: 'queued', resolved: true })
  // The run fails while the socket is down; its done event is lost.
  state.runs.set(attemptId, 'failed')
  state.socket!.close({ code: 4000, reason: 'transient' })
  await expect.poll(() => state.connects, { timeout: 8000 }).toBe(2)
  await expect.poll(() => state.statusCalls).toEqual([attemptId])
  await settleReads(page, STATUS)
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extraction failed')
  await expect(rowStatus(page)).toHaveText('failed')
})

test('only the newest status GET of an attempt applies: an older unknown after a newer running changes nothing', async ({ page }) => {
  const older = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  await clickExtract(page, state)
  await settleExtractReplies(page)
  state.statusSteps.push({ gate: older.promise, body: { state: 'unknown', boot_id: 'boot-1' } }, { body: { state: 'running', boot_id: 'boot-1' } })
  // The restore's GET is held; the reconnect's newer GET answers first.
  await switchAndCommit(page, state, '2')
  await switchAndCommit(page, state, '1')
  await expect.poll(() => state.statusCalls.length).toBe(1)
  state.socket!.close({ code: 4000, reason: 'transient' })
  await expect.poll(() => state.statusCalls.length, { timeout: 8000 }).toBe(2)
  await expect(rowStatus(page)).toHaveText('extracting')
  const reads = (await fetchStats(page, STATUS)).reads
  older.resolve()
  await afterBodyRead(page, STATUS, reads)
  await expect(rowStatus(page)).toHaveText('extracting')
  await expect(extractButton(page)).toBeDisabled()
})

test("a 202 that echoes another attempt's id does not settle the row", async ({ page }) => {
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ body: { attempt_id: 'another-attempt-0001', state: 'failed', boot_id: 'boot-1' } })
  await clickExtract(page, state)
  await settleExtractReplies(page)
  expect(await entryOf(page, KEY())).toMatchObject({ status: 'extracting', resolved: false })
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Submitting extraction request...')
  await expect(extractButton(page)).toBeDisabled()
})

test('a stored name with a trailing space keeps its attempt across A→B→A and matches its events exactly', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page)
  state.storedSuffix = ' '
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise })
  const attemptId = await clickExtract(page, state)
  await switchAndCommit(page, state, '2')
  await switchAndCommit(page, state, '1')
  await expect(rowStatus(page)).toHaveText('extracting')
  await expect(extractButton(page)).toBeDisabled()
  reply.resolve()
  await settleExtractReplies(page)
  await expect(rowStatus(page)).toHaveText('queued')
  // The same name without the space is another file: no change.
  state.socket!.send(JSON.stringify({ kind: 'extraction', event: 'done', status: 'failed', corpus_id: 1, base_name: 'stored-paper', filename: 'stored-paper.pdf', attempt_id: attemptId }))
  state.socket!.send(JSON.stringify({ kind: 'extraction', event: 'started', corpus_id: 1, base_name: 'stored-paper', filename: 'stored-paper.pdf ', attempt_id: attemptId }))
  await expect(rowStatus(page)).toHaveText('extracting')
  expect(state.extractBodies).toHaveLength(1)
})

test('a terminal result restored while its storage write fails stays in the session until it is saved', async ({ page }) => {
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  const attemptId = await clickExtract(page, state)
  await settleExtractReplies(page)
  await switchAndCommit(page, state, '2')
  // The run fails while B is shown.
  sendFrame(state, { event: 'done', status: 'failed', attempt_id: attemptId })
  await expect.poll(async () => (await entryOf(page, KEY()))?.status).toBe('failed')
  await page.evaluate((key) => { (window as any).__dtFailKey = key }, A_KEY)
  await switchAndCommit(page, state, '1')
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extraction failed')
  expect((await entryOf(page, KEY()))?.status).toBe('failed')
  await page.evaluate(() => { (window as any).__dtFailKey = '' })
  await switchAndCommit(page, state, '2')
  await switchAndCommit(page, state, '1')
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extraction failed')
  expect(await entryOf(page, KEY())).toBeNull()
  expect(JSON.parse((await savedRows(page, A_KEY))!)).toEqual([
    expect.objectContaining({ backendFilename: 'stored-paper.pdf', status: 'failed', message: 'Extraction failed' }),
  ])
})

// The 10-minute cutoff holds even when the deadline timer runs late: the
// page's wall clock is set to 600,001 ms after the click without running
// any timer (setSystemTime), so only the cutoff checks themselves can act.
test('an overdue retry callback at 600,001 ms sends nothing and gives outcome unknown', async ({ page }) => {
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  state.abortAll = true
  await page.clock.pauseAt((await pageNow(page)) + 1000)
  await clickExtract(page, state)
  await failuresHandled(page)
  const { startedAt, retryDueAt } = (await entryOf(page, KEY()))!
  expect(retryDueAt - startedAt).toBe(2_000)
  await page.clock.setSystemTime(startedAt + 600_001)
  // Runs the retry timer (due 2 s after the failure) and nothing later.
  await page.clock.runFor(2_000)
  expect((await entryOf(page, KEY()))?.status).toBe('unknown')
  expect((await fetchStats(page, EXTRACT_POST)).calls).toBe(1)
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  await expect(extractButton(page)).toBeEnabled()
})

test('an overdue 202 at 600,001 ms is ignored: outcome unknown', async ({ page }) => {
  const reply = deferred()
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  state.extractSteps.push({ gate: reply.promise })
  await page.clock.pauseAt((await pageNow(page)) + 1000)
  await clickExtract(page, state)
  const { startedAt } = (await entryOf(page, KEY()))!
  await page.clock.setSystemTime(startedAt + 600_001)
  reply.resolve()
  await expect.poll(async () => (await fetchStats(page, EXTRACT_POST)).reads).toBe(1)
  await expect.poll(async () => (await entryOf(page, KEY()))?.status).toBe('unknown')
  expect((await entryOf(page, KEY()))?.resolved).toBe(false)
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  await expect(extractButton(page)).toBeEnabled()
})

test('an overdue reconciliation reply at 600,001 ms is ignored: outcome unknown', async ({ page }) => {
  const held = deferred()
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  state.extractSteps.push({ abort: 'reply' }, { status: 403, body: { error: 'Only corpus owners or editors can change corpus data' } })
  state.statusSteps.push({ gate: held.promise, body: { state: 'running', boot_id: 'boot-1' } })
  await page.clock.pauseAt((await pageNow(page)) + 1000)
  await clickExtract(page, state)
  await failuresHandled(page)
  await page.clock.runFor(2_000)
  await expect.poll(() => state.statusCalls.length).toBe(1)
  const { startedAt } = (await entryOf(page, KEY()))!
  await page.clock.setSystemTime(startedAt + 600_001)
  held.resolve()
  await expect.poll(async () => (await fetchStats(page, STATUS)).reads).toBe(1)
  await expect.poll(async () => (await entryOf(page, KEY()))?.status).toBe('unknown')
  expect((await entryOf(page, KEY()))?.resolved).toBe(false)
  await expect(extractButton(page)).toBeEnabled()
})

test('a held same-boot failed reply still applies after a newer status GET answered 502', async ({ page }) => {
  const older = deferred()
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  await clickExtract(page, state)
  await settleExtractReplies(page)
  state.statusSteps.push({ gate: older.promise, body: { state: 'failed', boot_id: 'boot-1' } }, { status: 502 })
  // The restore's GET is held; the reconnect's newer GET fails.
  await switchAndCommit(page, state, '2')
  await switchAndCommit(page, state, '1')
  await expect.poll(() => state.statusCalls.length).toBe(1)
  state.socket!.close({ code: 4000, reason: 'transient' })
  await expect.poll(() => state.statusCalls.length, { timeout: 8000 }).toBe(2)
  // The newer GET's 502 has been read and handled.
  await afterBodyRead(page, STATUS, 0)
  await expect(rowStatus(page)).toHaveText('queued')
  older.resolve()
  await expect(rowStatus(page)).toHaveText('failed')
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extraction failed')
  await expect(extractButton(page)).toBeEnabled()
})

// --- final review: a failed status check is re-checked (FE-73), a 202 without an attempt id ---

const warningsOf = (page: import('@playwright/test').Page) => {
  const warnings: string[] = []
  page.on('console', (message) => {
    if (message.type() === 'warning') warnings.push(message.text())
  })
  return warnings
}

// An acknowledged attempt whose run ended while the socket was down; the
// page clock is paused, and the reconnect (3 s) is run with it.
async function reconnectWithClock(page: import('@playwright/test').Page, state: BootedCorpora) {
  const connects = state.connects
  state.socket!.close({ code: 4000, reason: 'transient' })
  await expect.poll(async () => {
    await page.clock.runFor(500)
    return state.connects
  }).toBe(connects + 1)
}

async function acknowledgedWithClock(page: import('@playwright/test').Page) {
  const state = await bootCorpora(page, { clock: true })
  await uploadPdfRow(page)
  const attemptId = await clickExtract(page, state)
  await settleExtractReplies(page)
  expect(await entryOf(page, KEY())).toMatchObject({ status: 'queued', resolved: true })
  await page.clock.pauseAt((await pageNow(page)) + 1000)
  return { state, attemptId }
}

// The entry's failed status check has been handled: its re-check is scheduled.
async function recheckScheduled(page: import('@playwright/test').Page, count: number) {
  await expect.poll(async () => {
    const entry = await entryOf(page, KEY())
    return entry?.statusRecheckPending && entry.statusRechecks === count
  }).toBe(true)
  return (await entryOf(page, KEY()))!.statusDueAt - (await pageNow(page))
}

test('a reconnect status GET answered 502 with the done event missed is re-checked at 5 s; the failed reply settles the row', async ({ page }) => {
  const warnings = warningsOf(page)
  const { state, attemptId } = await acknowledgedWithClock(page)
  state.runs.set(attemptId, 'failed')
  state.statusSteps.push({ status: 502 })
  await reconnectWithClock(page, state)
  expect(await recheckScheduled(page, 1)).toBe(5_000)
  expect(state.statusCalls).toEqual([attemptId])
  expect(warnings.some((w) => w.includes('[extract] status check failed') && w.includes(attemptId))).toBe(true)
  await expect(rowStatus(page)).toHaveText('queued')
  await expect(extractButton(page)).toBeDisabled()
  await page.clock.runFor(4_999)
  expect(state.statusCalls).toHaveLength(1)
  await page.clock.runFor(1)
  await expect.poll(() => state.statusCalls.length).toBe(2)
  await expect(rowStatus(page)).toHaveText('failed')
  await expect(uploadRow(page, 'paper.pdf')).toContainText('Extraction failed')
  await expect(extractButton(page)).toBeEnabled()
})

test('failed status re-checks go out after 5 s, 30 s, then every 60 s; when the 10th fails the outcome is unknown', async ({ page }) => {
  const { state, attemptId } = await acknowledgedWithClock(page)
  for (let i = 0; i < 11; i += 1) state.statusSteps.push({ status: 503 })
  await reconnectWithClock(page, state)
  const delays = [5_000, 30_000, 60_000, 60_000, 60_000, 60_000, 60_000, 60_000, 60_000, 60_000]
  for (const [index, delay] of delays.entries()) {
    expect(await recheckScheduled(page, index + 1)).toBe(delay)
    await page.clock.runFor(delay)
    await expect.poll(() => state.statusCalls.length).toBe(index + 2)
  }
  await expect.poll(async () => (await entryOf(page, KEY()))?.status).toBe('unknown')
  expect((await entryOf(page, KEY()))?.statusRecheckPending).toBe(false)
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  await expect(extractButton(page)).toBeEnabled()
  await page.clock.runFor(120_000)
  expect(state.statusCalls).toEqual(new Array(11).fill(attemptId))
})

test('a 202 without any attempt id is outcome unknown at once and logged', async ({ page }) => {
  const warnings = warningsOf(page)
  const state = await bootCorpora(page)
  await uploadPdfRow(page)
  state.extractSteps.push({ body: { state: 'queued', boot_id: 'boot-1' } })
  const attemptId = await clickExtract(page, state)
  await settleExtractReplies(page)
  expect(await entryOf(page, KEY())).toMatchObject({ status: 'unknown', resolved: false })
  await expect(uploadRow(page, 'paper.pdf')).toContainText(UNKNOWN)
  await expect(extractButton(page)).toBeEnabled()
  expect(warnings.some((w) => w.includes('[extract] 202 without attempt_id') && w.includes(attemptId))).toBe(true)
})
