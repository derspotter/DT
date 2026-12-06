import express from 'express';
import cors from 'cors';
import multer from 'multer';
import path from 'path';
import fs from 'fs';
import http from 'node:http';
import os from 'os';
import { fileURLToPath } from 'url';
import { dirname } from 'path';
import crypto from 'crypto';
import zlib from 'zlib';
import { pipeline } from 'node:stream/promises';
import Database from 'better-sqlite3';
import bcrypt from 'bcryptjs';
import jwt from 'jsonwebtoken';
import nodemailer from 'nodemailer';
import { bucketCounts, listDownloads, listIngestRuns, readIngestStats, readWorkStateCounts, workStatus } from './pipelineReads.js';
import { listCorpus, corpusStageStatuses, ensureWorkSortKeys } from './corpusList.js';
import { cachedStatement, tableExists, listTableColumns, parseJson } from './dbHelpers.js';
import { normalizeDoi, normalizeOpenAlexId } from './identifiers.js';
import { createPythonRunner } from './pythonProcess.js';
import { createTicketStore } from './downloadTickets.js';
import { tokenMailContent } from './authMail.js';
import { getPasswordHasher } from './passwordHasher.js';
import { createLoginLimiter } from './loginLimiter.js';
import {
  ensureSeedSchema,
  upsertSearchRunCorpus,
  listSeedSources,
  listSeedCandidates,
  countSeedCandidates,
  seedStateCountLimit,
  hideSeedSource,
  dismissSeedCandidates,
  dismissAllSeedCandidates,
  resolveSeedDocumentPath,
  createStateResolver,
  findSeedCandidateDownloads,
  isSeedSourceType,
  openAlexRateLimitText,
} from './seed.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// Allowed seed-candidate sort keys: the six SQL sorts (title/year/authors/
// source/refs/cited_by) plus the two JS-only sorts (metadata/download).
const SEED_CANDIDATE_SORT_KEYS = new Set(['title', 'year', 'authors', 'source', 'refs', 'cited_by', 'metadata', 'download']);
// The two sorts that SQL cannot express: state is resolved in JS, so these
// need the whole seed in memory (see the guard in the candidates route).
const SEED_STATE_SORTS = new Set(['metadata', 'download']);

function findUpwards(startDir, childName) {
  // Walk up parents until we find a directory or file named `childName`.
  // This keeps paths working both in Docker (/usr/src/app/...) and locally.
  let current = startDir;
  while (true) {
    const candidate = path.join(current, childName);
    if (fs.existsSync(candidate)) {
      return candidate;
    }
    const parent = path.dirname(current);
    if (parent === current) {
      return null;
    }
    current = parent;
  }
}

function isValidDlLitProjectDir(candidate) {
  if (!candidate) return false;
  const dlLitDir = path.join(candidate, 'dl_lit');
  const dbManagerFile = path.join(dlLitDir, 'db_manager.py');
  return fs.existsSync(dlLitDir) && fs.existsSync(dbManagerFile);
}

function findDlLitProjectDir(startDir) {
  let current = startDir;
  while (true) {
    const direct = path.basename(current) === 'dl_lit_project' ? current : null;
    if (isValidDlLitProjectDir(direct)) {
      return direct;
    }
    const nested = path.join(current, 'dl_lit_project');
    if (isValidDlLitProjectDir(nested)) {
      return nested;
    }
    const parent = path.dirname(current);
    if (parent === current) {
      return null;
    }
    current = parent;
  }
}

function resolveUploadsDir(repoRoot) {
  const fromEnv = process.env.RAG_FEEDER_UPLOADS_DIR;
  if (fromEnv) {
    return fromEnv;
  }
  const containerRoot = '/usr/src/app';
  if (fs.existsSync(containerRoot)) {
    return path.join(containerRoot, 'uploads');
  }
  return path.join(repoRoot, 'uploads');
}

// --- Define Container Paths ---
const envProjectDir = process.env.RAG_FEEDER_DL_LIT_PROJECT_DIR;
const fallbackProjectDir = path.join(__dirname, '..', '..', 'dl_lit_project');
const DL_LIT_PROJECT_DIR =
  [envProjectDir, findDlLitProjectDir(__dirname), findUpwards(__dirname, 'dl_lit_project'), fallbackProjectDir]
    .find((dir) => isValidDlLitProjectDir(dir)) || fallbackProjectDir;
const DL_LIT_CODE_DIR = path.join(DL_LIT_PROJECT_DIR, 'dl_lit');
const REPO_ROOT = path.dirname(DL_LIT_PROJECT_DIR);
const UPLOADS_DIR = resolveUploadsDir(REPO_ROOT);
const ARTIFACTS_DIR = process.env.RAG_FEEDER_ARTIFACTS_DIR || path.join(DL_LIT_PROJECT_DIR, 'artifacts');
const BIB_OUTPUT_DIR = path.join(ARTIFACTS_DIR, 'bibliographies');
const EXTRACTION_UPLOAD_MISSING = 'Uploaded PDF not found (and no extracted pages exist). Please re-upload the PDF.';
// The original name's share of a staged name `<uuid>-<name>`, in UTF-8 bytes:
// 37 (UUID + '-') + 150 leaves 255 - 187 = 68 bytes for derived suffixes such as `_refs_physical_p100.pdf`.
const STAGED_NAME_MAX_BYTES = 150;

// Cuts a file name to at most maxBytes UTF-8 bytes, keeping its extension
// whenever it fits (only a longer one is cut) and never splitting a code point.
function clampUtf8Name(name, maxBytes) {
  if (Buffer.byteLength(name) <= maxBytes) return name;
  let ext = path.extname(name);
  if (Buffer.byteLength(ext) > maxBytes) ext = '';
  let budget = maxBytes - Buffer.byteLength(ext);
  let stem = '';
  for (const char of name.slice(0, name.length - ext.length)) {
    const bytes = Buffer.byteLength(char);
    if (bytes > budget) break;
    stem += char;
    budget -= bytes;
  }
  // A cut can end the stem on a dot ('x.v.json' -> 'x.' + '.json'); the import's
  // path check refuses '..', so trailing dots and spaces go.
  stem = stem.replace(/[.\s]+$/u, '');
  return (stem + ext) || 'upload';
}

// multer 2.0.2 does not pass busboy's defParamCharset, so a plain
// filename="…" parameter arrives as busboy's latin1 reading of the UTF-8 bytes
// the browser sent. Re-decode those bytes as UTF-8 when they are valid UTF-8.
// A name with any char above U+00FF came from filename* and is already decoded.
// A name made only of chars up to U+00FF cannot be told apart from an
// extended one, so a filename* name like 'MÃ¼ller.pdf' becomes 'Müller.pdf'
// (accepted, spec D6). ignoreBOM keeps a leading U+FEFF.
export function recoverUtf8Name(value) {
  const text = String(value ?? '');
  if (/[^\u0000-\u00ff]/u.test(text)) return text;
  const bytes = Buffer.from(text, 'latin1');
  if (!bytes.some((byte) => byte >= 0x80)) return text;
  try {
    return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    return text;
  }
}

// True when every existing component of target below root is a real
// directory (lstat, no symlinks) and the deepest existing one resolves
// strictly inside root (never root itself). Missing trailing components are
// fine: the extraction creates them. Any error answers false.
function checkArtifactPath(root, target) {
  try {
    const rootReal = fs.realpathSync(root);
    const rel = path.relative(root, target);
    if (!rel || rel === '..' || rel.startsWith(`..${path.sep}`) || path.isAbsolute(rel)) return false;
    let current = root;
    let deepest = root;
    for (const part of rel.split(path.sep)) {
      current = path.join(current, part);
      let stat;
      try {
        stat = fs.lstatSync(current);
      } catch (error) {
        if (error?.code === 'ENOENT') break;
        throw error;
      }
      if (!stat.isDirectory()) return false;
      deepest = current;
    }
    return fs.realpathSync(deepest).startsWith(`${rootReal}${path.sep}`);
  } catch (error) {
    console.error(`[artifact-path] check failed for ${target}: ${error?.code ?? 'no code'} ${error?.message ?? error}`);
    return false;
  }
}

// BIB_OUTPUT_DIR/corpora, created on first use (start-up creates only
// BIB_OUTPUT_DIR); true only when it is a real directory, not a symlink.
function ensureCorporaDir() {
  const dir = path.join(BIB_OUTPUT_DIR, 'corpora');
  try {
    fs.mkdirSync(dir);
  } catch (error) {
    if (error?.code !== 'EEXIST') {
      console.error(`[artifact-path] mkdir ${dir} failed: ${error?.code ?? 'no code'} ${error?.message ?? error}`);
      return false;
    }
  }
  try {
    return fs.lstatSync(dir).isDirectory();
  } catch (error) {
    console.error(`[artifact-path] lstat ${dir} failed: ${error?.code ?? 'no code'} ${error?.message ?? error}`);
    return false;
  }
}

// True when the scraper would find an input in dir: the rule of
// _list_input_pdfs (APIscraper_v2.py) for a lowercase-.pdf, non-hidden
// regular file, walking non-hidden subdirectories and never a symlink
// (Dirent types come from lstat). Reuse selection uses it, so a directory
// the scraper would skip never wins.
function hasScraperInputPdf(dir) {
  let entries;
  try {
    entries = fs.readdirSync(dir, { withFileTypes: true });
  } catch (error) {
    if (error?.code !== 'ENOENT') console.error(`[artifact-path] readdir ${dir} failed: ${error?.code ?? 'no code'} ${error?.message ?? error}`);
    return false;
  }
  const visible = entries.filter((entry) => !entry.name.startsWith('.'));
  if (visible.some((entry) => entry.isFile() && entry.name.endsWith('.pdf'))) return true;
  return visible.some((entry) => entry.isDirectory() && hasScraperInputPdf(path.join(dir, entry.name)));
}

// A sidecar is read only when it is a regular file, never through a symlink.
function isRegularFile(filePath) {
  try {
    return fs.lstatSync(filePath).isFile();
  } catch {
    return false;
  }
}
const GET_BIB_PAGES_SCRIPT = path.join(DL_LIT_CODE_DIR, 'get_bib_pages.py');
const API_SCRAPER_SCRIPT = path.join(DL_LIT_CODE_DIR, 'APIscraper_v2.py');
const DEFAULT_DB_PATH = path.join(DL_LIT_PROJECT_DIR, 'data', 'literature.db');
const DB_PATH = process.env.RAG_FEEDER_DB_PATH || DEFAULT_DB_PATH;
const OPENALEX_QUOTA_STALE_MS = 24 * 60 * 60 * 1000;

function openalexQuotaPath() {
  // Resolved per request so tests (and admins) can point it elsewhere via env.
  const override = String(process.env.RAG_FEEDER_OPENALEX_QUOTA_PATH || '').trim();
  return override || path.join(path.dirname(DB_PATH), 'openalex_quota.json');
}

function readOpenAlexQuota() {
  let parsed;
  try {
    parsed = JSON.parse(fs.readFileSync(openalexQuotaPath(), 'utf8'));
  } catch (err) {
    if (err && err.code !== 'ENOENT') {
      console.warn(`[openalex-quota] could not read quota snapshot: ${err.message}`);
    }
    return { available: false };
  }
  if (!parsed || typeof parsed !== 'object') return { available: false };
  const now = Date.now();
  const observedMs = Date.parse(parsed.observed_at || '');
  const resetMs = Date.parse(parsed.reset_at || '');
  return {
    ...parsed,
    available: true,
    stale: !Number.isFinite(observedMs) || now - observedMs > OPENALEX_QUOTA_STALE_MS,
    reset_in_seconds: Number.isFinite(resetMs) ? Math.max(0, Math.round((resetMs - now) / 1000)) : null,
  };
}
const FRONTEND_URL = process.env.RAG_FEEDER_FRONTEND_URL || 'https://genkia.de';
const SMTP_FROM = process.env.RAG_FEEDER_SMTP_FROM || process.env.SMTP_FROM || 'noreply@example.com';
const PYTHON_SCRIPTS_DIR = path.join(__dirname, '..', 'scripts');
const KEYWORD_SEARCH_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'keyword_search.py');
// Must match SORT_OPTIONS in dl_lit/keyword_search.py
const KEYWORD_SEARCH_SORTS = new Set(['relevance', 'cited_by_count', 'newest', 'oldest']);
const GRAPH_3D_EXPORT_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'graph_3d_export.py');
const GRAPH_3D_CACHE_VERSION = 9;
// Keep in sync with the frontend "Works shown" default (ThreeGraph.svelte).
// The startup pre-warm builds this snapshot, so a mismatch means the user's
// first load is a cold ~15s layout build instead of an instant cache hit.
const GRAPH_3D_DEFAULT_MAX_NODES = 25000;
const GRAPH_3D_GROUP_BY = new Set(['field', 'source_path', 'type', 'region', 'year', 'component']);
// A built snapshot is served immediately; if it is older than this it is also
// rebuilt in the background (stale-while-revalidate) so opens stay instant.
const GRAPH_3D_SNAPSHOT_TTL_MS = 60 * 60 * 1000;
// Shared in-flight builds keyed by snapshot key, so concurrent requests await
// one build instead of spawning duplicates.
const graph3dBuilds = new Map();
const GRAPH_3D_SNAPSHOT_DIR =
  process.env.RAG_FEEDER_GRAPH_3D_SNAPSHOT_DIR || path.join(path.dirname(DB_PATH), 'graph_3d_snapshots');
const INGEST_ENQUEUE_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'ingest_enqueue.py');
const INGEST_IMPORT_SEED_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'ingest_import_seed.py');
const SEED_PROMOTE_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'seed_promote.py');
const SEED_EXPAND_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'seed_expand.py');
const EXPORT_BUNDLE_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'export_bundle.py');
const PDF_PAGE_COUNT_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'pdf_page_count.py');
const LLM_UPLOAD_PDF_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'llm_upload_pdf.py');
const LLM_DELETE_UPLOAD_SCRIPT = path.join(PYTHON_SCRIPTS_DIR, 'llm_delete_upload.py');
const LOCAL_VENV_PYTHON = path.join(REPO_ROOT, '.venv', 'bin', 'python');
const PYTHON_EXEC = process.env.RAG_FEEDER_PYTHON || (fs.existsSync(LOCAL_VENV_PYTHON) ? LOCAL_VENV_PYTHON : 'python');
const KANTROPOS_CORPORA_ROOT =
  process.env.RAG_FEEDER_KANTROPOS_CORPORA_ROOT || '/data/projects/kantropos/corpora';
const PDF_LIBRARY_DIR =
  process.env.RAG_FEEDER_PDF_LIBRARY_DIR || path.join(path.dirname(DB_PATH), 'pdf_library');
const EMPTY_ZIP_BUFFER = Buffer.from([
  0x50, 0x4b, 0x05, 0x06,
  0x00, 0x00, 0x00, 0x00,
  0x00, 0x00, 0x00, 0x00,
  0x00, 0x00, 0x00, 0x00,
  0x00, 0x00, 0x00, 0x00,
  0x00, 0x00,
]);

function isStubMode() {
  return process.env.RAG_FEEDER_STUB === '1';
}

export function resolveAuthConfig() {
  if (isStubMode()) {
    return {
      jwtSecret: 'stub-jwt-secret',
      adminUsername: 'stub-admin',
      adminPassword: 'stub-password',
    };
  }

  const jwtSecret = String(process.env.RAG_FEEDER_JWT_SECRET || '').trim();
  const adminUsername = String(process.env.RAG_ADMIN_USER || '').trim();
  const adminPassword = String(process.env.RAG_ADMIN_PASSWORD || '');
  const missing = [];

  if (!jwtSecret) missing.push('RAG_FEEDER_JWT_SECRET');
  if (!adminUsername) missing.push('RAG_ADMIN_USER');
  if (!adminPassword) missing.push('RAG_ADMIN_PASSWORD');

  if (missing.length) {
    throw new Error(`[auth] Missing required environment variables: ${missing.join(', ')}`);
  }

  return { jwtSecret, adminUsername, adminPassword };
}

function slugifyKantroposCorpusName(name) {
  return String(name || '')
    .normalize('NFKD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
}

function parseKantroposTargets() {
  const defaultNames = ['Anthropozän & Nachhaltiges Management'];
  const raw = String(process.env.RAG_FEEDER_KANTROPOS_CORPORA || '').trim();
  let values = defaultNames;
  if (raw) {
    try {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed) && parsed.length > 0) {
        values = parsed;
      }
    } catch {
      values = raw
        .split(/\r?\n|,/)
        .map((value) => value.trim())
        .filter(Boolean);
    }
  }
  return values
    .map((entry) => {
      if (typeof entry === 'string') {
        const name = entry.trim();
        if (!name) return null;
        return {
          id: slugifyKantroposCorpusName(name),
          name,
          path: path.join(KANTROPOS_CORPORA_ROOT, name),
        };
      }
      if (!entry || typeof entry !== 'object') return null;
      const name = String(entry.name || '').trim();
      if (!name) return null;
      const id = String(entry.id || slugifyKantroposCorpusName(name)).trim();
      const targetPath = String(entry.path || path.join(KANTROPOS_CORPORA_ROOT, name)).trim();
      if (!id || !targetPath) return null;
      return { id, name, path: targetPath };
    })
    .filter(Boolean);
}

const KANTROPOS_TARGETS = parseKantroposTargets();
let smtpTransport = null;

const STUB_RESULTS = {
  keywordResults: [
    {
      id: 'W2175056322',
      openalex_id: 'W2175056322',
      title: 'The New Institutional Economics',
      authors: 'Ronald H. Coase',
      year: 2002,
      type: 'book-chapter',
      doi: '10.1017/cbo9780511613807.002',
    },
    {
      id: 'W2015930340',
      openalex_id: 'W2015930340',
      title: 'The Nature of the Firm',
      authors: 'Ronald H. Coase',
      year: 1937,
      type: 'journal-article',
      doi: '10.1111/j.1468-0335.1937.tb00002.x',
    },
  ],
  corpus: [
    {
      id: 1,
      title: 'The New Institutional Economics',
      year: 2002,
      source: 'Seed bibliography',
      status: 'matched',
      doi: '10.1017/cbo9780511613807.002',
      openalex_id: 'W2175056322',
    },
    {
      id: 2,
      title: 'Markets and Hierarchies',
      year: 1975,
      source: 'Keyword search',
      status: 'queued_download',
      doi: null,
      openalex_id: 'W1974636593',
    },
  ],
  downloads: [
    {
      id: 101,
      title: 'The New Institutional Economics',
      status: 'queued',
      attempts: 0,
    },
    {
      id: 102,
      title: 'Markets and Hierarchies',
      status: 'in_progress',
      attempts: 1,
    },
  ],
  graph: {
    nodes: [
      { id: 'W2175056322', title: 'The New Institutional Economics', year: 2002, type: 'book-chapter' },
      { id: 'W2015930340', title: 'The Nature of the Firm', year: 1937, type: 'journal-article' },
    ],
    edges: [{ source: 'W2175056322', target: 'W2015930340', relationship_type: 'references' }],
    stats: {
      node_count: 2,
      edge_count: 1,
      relationship_counts: { references: 1, cited_by: 0 },
    },
  },
};

function ensureColumn(db, tableName, columnName, columnType) {
  const columns = db.prepare(`PRAGMA table_info(${tableName})`).all().map((row) => row.name);
  if (!columns.includes(columnName)) {
    db.prepare(`ALTER TABLE ${tableName} ADD COLUMN ${columnName} ${columnType}`).run();
  }
}

function tableRowCount(db, tableName) {
  if (!tableExists(db, tableName)) return 0;
  try {
    const row = db.prepare(`SELECT COUNT(*) AS count FROM ${tableName}`).get();
    return Number(row?.count || 0);
  } catch {
    return 0;
  }
}

export function buildGraph3dRequest(req) {
  const requestedMaxNodes = coerceInt(req.query?.max_nodes ?? req.query?.maxNodes, GRAPH_3D_DEFAULT_MAX_NODES);
  // 0 means "no cap" (show the whole corpus); otherwise clamp to a sane range.
  const maxNodes = requestedMaxNodes === 0
    ? 0
    : Math.max(1000, Math.min(100000, requestedMaxNodes || GRAPH_3D_DEFAULT_MAX_NODES));
  const relationship = req.query?.relationship || 'both';
  const status = 'downloaded';
  const scope = 'all';
  const yearFrom = coerceInt(req.query?.year_from || req.query?.yearFrom, null);
  const yearTo = coerceInt(req.query?.year_to || req.query?.yearTo, null);
  // 'all' (or an absent param) keeps the historical global view that merges
  // every corpus; anything else scopes the graph to one corpus (spec line 22).
  const requestedCorpus = String(req.query?.corpus_id ?? req.query?.corpusId ?? '').trim();
  // Corpus ids are integer primary keys: anything else ("1.5", "0", "-3")
  // means the global view rather than an argument argparse will reject.
  const parsedCorpusId = coerceInt(requestedCorpus, null);
  const corpusId = !requestedCorpus || requestedCorpus.toLowerCase() === 'all'
    || !Number.isInteger(parsedCorpusId) || parsedCorpusId <= 0
    ? null
    : parsedCorpusId;
  const requestedGroupBy = String(req.query?.group_by || req.query?.groupBy || 'field');
  const groupBy = GRAPH_3D_GROUP_BY.has(requestedGroupBy) ? requestedGroupBy : 'field';
  let dbModifiedMs = 0;
  try {
    dbModifiedMs = Math.floor(fs.statSync(DB_PATH).mtimeMs);
  } catch {
    dbModifiedMs = 0;
  }
  return { maxNodes, relationship, status, scope, yearFrom, yearTo, corpusId, groupBy, dbModifiedMs };
}

function graph3dScriptArgs(options, extraArgs = []) {
  const args = [
    '--db-path',
    DB_PATH,
    '--max-nodes',
    String(options.maxNodes),
    '--relationship',
    options.relationship,
    '--status',
    options.status,
    '--group-by',
    options.groupBy || 'field',
    '--require-downloaded-metadata',
    ...extraArgs,
  ];
  if (options.yearFrom !== null) args.push('--year-from', String(options.yearFrom));
  if (options.yearTo !== null) args.push('--year-to', String(options.yearTo));
  if (options.corpusId !== null && options.corpusId !== undefined) {
    args.push('--corpus-id', String(options.corpusId));
  }
  return args;
}

export function graph3dSnapshotKey(options) {
  // Intentionally excludes the DB modification time: the enrich/download workers
  // touch the DB constantly, so keying on mtime made nearly every open a cold
  // ~30s rebuild. A param set now maps to one stable cache dir, refreshed in the
  // background when stale (see GRAPH_3D_SNAPSHOT_TTL_MS).
  const keyPayload = JSON.stringify({
    version: GRAPH_3D_CACHE_VERSION,
    maxNodes: options.maxNodes,
    relationship: options.relationship,
    status: options.status,
    scope: options.scope,
    yearFrom: options.yearFrom,
    yearTo: options.yearTo,
    corpusId: options.corpusId,
    groupBy: options.groupBy,
  });
  return crypto.createHash('sha256').update(keyPayload).digest('hex').slice(0, 20);
}

function graph3dSnapshotPath(key, fileName = '') {
  return path.join(GRAPH_3D_SNAPSHOT_DIR, key, fileName);
}

// scope.json records which corpus a snapshot was built for (null = the
// admin-only merged view), so the key-addressed cluster/file routes can check
// access without trusting a client-supplied corpus.
export function graph3dScopePath(key) {
  return graph3dSnapshotPath(key, 'scope.json');
}

export function writeGraph3dScope(key, corpusId, dir = graph3dSnapshotPath(key)) {
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, 'scope.json'), JSON.stringify({ corpusId: corpusId ?? null }));
}

// Returns { corpusId } or null when the sidecar is missing or malformed
// (pre-sidecar caches stay admin-only until their TTL rebuild writes one).
export function readGraph3dScope(key) {
  try {
    const parsed = JSON.parse(fs.readFileSync(graph3dScopePath(key), 'utf-8'));
    const corpusId = parsed?.corpusId;
    if (corpusId === null) return { corpusId: null };
    return Number.isInteger(corpusId) && corpusId > 0 ? { corpusId } : null;
  } catch {
    return null;
  }
}

// The admin reads every work; anyone else only works in a corpus they belong to.
export function workReadableByUser(db, user, workId, authConfig = resolveAuthConfig()) {
  if (isAdminUser(user, authConfig)) return true;
  if (!user?.id) return false;
  return Boolean(
    db
      .prepare(
        `SELECT EXISTS (
           SELECT 1 FROM corpus_works cw
           JOIN user_corpora uc ON uc.corpus_id = cw.corpus_id
           WHERE cw.work_id = ? AND uc.user_id = ?
         ) AS readable`
      )
      .get(workId, user.id)?.readable
  );
}

// Resolves a 3D graph node id to its works row, one probe per accepted form:
// digits or the exporter's fallback `work:<digits>` read the primary key; any
// other id tries openalex_id, then normalized_doi (the DOI node id is
// normalize_doi(doi)). The `!= ''` terms let SQLite use the partial unique
// indexes idx_works_openalex_id / idx_works_normalized_doi.
export function findGraphNodeWork(db, nodeId, selectList, columns) {
  const text = String(nodeId ?? '');
  const idMatch = text.match(/^\d+$/) || text.match(/^work:(\d+)$/);
  if (idMatch) {
    return db.prepare(`SELECT ${selectList} FROM works w WHERE w.id = ? LIMIT 1`).get(Number(idMatch[1] ?? idMatch[0]));
  }
  if (columns.has('openalex_id')) {
    const row = db
      .prepare(`SELECT ${selectList} FROM works w WHERE w.openalex_id = ? AND w.openalex_id != '' LIMIT 1`)
      .get(text);
    if (row) return row;
  }
  if (columns.has('normalized_doi')) {
    return db
      .prepare(`SELECT ${selectList} FROM works w WHERE w.normalized_doi = ? AND w.normalized_doi != '' LIMIT 1`)
      .get(text);
  }
  return undefined;
}

// Build a snapshot into a temp dir, then swap it into place, so readers never
// see a half-written snapshot. Concurrent callers for the same key share one
// build. Returns the manifest object.
function buildGraph3dSnapshot(options, key) {
  if (graph3dBuilds.has(key)) return graph3dBuilds.get(key);
  const finalDir = graph3dSnapshotPath(key);
  const buildDir = `${finalDir}.build-${Date.now()}`;
  const promise = (async () => {
    try {
      fs.mkdirSync(buildDir, { recursive: true });
      // Written into the build dir so it is swapped in together with the snapshot.
      writeGraph3dScope(key, options.corpusId, buildDir);
      await runPythonJson(
        GRAPH_3D_EXPORT_SCRIPT,
        graph3dScriptArgs(options, ['--snapshot-dir', buildDir]),
        { dbPath: DB_PATH, corpusId: options.corpusId, lowPriority: true }
      );
      // Pre-gzip the large payloads so snapshots download far smaller; the file
      // endpoint serves these when the client accepts gzip. edges.bin in
      // particular is mostly small node indices and compresses ~4x.
      for (const fileName of ['nodes_meta.json', 'clusters.json', 'nodes.bin', 'edges.bin']) {
        const filePath = path.join(buildDir, fileName);
        if (fs.existsSync(filePath)) {
          // Streamed, one file after another, so a multi-MB payload never blocks the event loop.
          await pipeline(fs.createReadStream(filePath), zlib.createGzip(), fs.createWriteStream(`${filePath}.gz`));
        }
      }
      const backupDir = `${finalDir}.old-${Date.now()}`;
      const hadExisting = fs.existsSync(finalDir);
      if (hadExisting) fs.renameSync(finalDir, backupDir);
      try {
        fs.renameSync(buildDir, finalDir);
      } catch (swapError) {
        // Restore the previous snapshot so the cache dir is never left missing
        // (which would cause cold rebuilds and transient 404s).
        if (hadExisting && !fs.existsSync(finalDir)) fs.renameSync(backupDir, finalDir);
        throw swapError;
      }
      if (fs.existsSync(backupDir)) fs.rmSync(backupDir, { recursive: true, force: true });
      return JSON.parse(fs.readFileSync(graph3dSnapshotPath(key, 'manifest.json'), 'utf-8'));
    } finally {
      if (fs.existsSync(buildDir)) fs.rmSync(buildDir, { recursive: true, force: true });
    }
  })().finally(() => graph3dBuilds.delete(key));
  graph3dBuilds.set(key, promise);
  return promise;
}

// Build the default 3D snapshot if it is missing, so the first Graph-tab open
// is served from cache instead of waiting ~30s for a cold build.
// Remove snapshot directories not refreshed within maxAgeMs. Cache keys change
// when params or the cache version change, so orphans from old keys/versions
// (and any leftover .build-/.old- temp dirs) age out and get cleaned up here.
function pruneGraph3dSnapshots(maxAgeMs = 7 * 24 * 60 * 60 * 1000) {
  try {
    if (!fs.existsSync(GRAPH_3D_SNAPSHOT_DIR)) return;
    const now = Date.now();
    for (const entry of fs.readdirSync(GRAPH_3D_SNAPSHOT_DIR, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      const dir = path.join(GRAPH_3D_SNAPSHOT_DIR, entry.name);
      let mtimeMs = 0;
      try {
        mtimeMs = fs.statSync(path.join(dir, 'manifest.json')).mtimeMs;
      } catch {
        try { mtimeMs = fs.statSync(dir).mtimeMs; } catch { mtimeMs = 0; }
      }
      if (mtimeMs && now - mtimeMs > maxAgeMs) {
        fs.rmSync(dir, { recursive: true, force: true });
      }
    }
  } catch (error) {
    console.warn('[graph3d] snapshot prune failed:', error.message);
  }
}

async function warmGraph3dSnapshot() {
  if (isStubMode()) return;
  pruneGraph3dSnapshots();
  try {
    const options = buildGraph3dRequest({ query: {} });
    const key = graph3dSnapshotKey(options);
    if (fs.existsSync(graph3dSnapshotPath(key, 'manifest.json'))) return;
    await buildGraph3dSnapshot(options, key);
    console.log('[graph3d] default snapshot pre-warmed');
  } catch (error) {
    console.warn('[graph3d] pre-warm failed:', error.message);
  }
}

// The build version a snapshot's resource URLs carry in ?v=: the manifest's
// generated_at, else its mtime floored; null when there is no manifest
// (ENOENT). Any other read or parse error is logged and thrown: it is not a
// rebuild, and the file route answers 500 for it.
function graph3dManifestVersion(key) {
  const manifestPath = graph3dSnapshotPath(key, 'manifest.json');
  try {
    const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf-8'));
    if (manifest?.generated_at) return String(manifest.generated_at);
    return String(Math.floor(fs.statSync(manifestPath).mtimeMs));
  } catch (error) {
    if (error?.code === 'ENOENT') return null;
    console.error(`[graph3d] could not read the manifest version of ${key}:`, error?.message || error);
    throw error;
  }
}

function decorateGraph3dManifest(manifest, key) {
  const base = `/api/graph/3d/snapshot/${encodeURIComponent(key)}`;
  const files = manifest?.files || {};
  // Cache-bust the resource URLs per build. The snapshot key is stable across
  // rebuilds (it excludes DB mtime), and the files carry max-age=600, so a
  // background rebuild could otherwise leave a browser pairing this fresh
  // manifest with a cached old nodes.bin/edges.bin. Take the version from the
  // manifest's own generated_at — written atomically with the rest of the
  // manifest and bumped on every rebuild — so the version always matches the
  // manifest being decorated (no separate stat() that could race a swap).
  // The fallback is the same rule the file route checks ?v= against.
  const version = manifest?.generated_at
    ? String(manifest.generated_at)
    : (graph3dManifestVersion(key) || '');
  const v = version ? `?v=${encodeURIComponent(version)}` : '';
  return {
    ...manifest,
    source: manifest?.source || 'snapshot',
    snapshot_key: key,
    files: {
      ...files,
      nodes: `${base}/nodes.bin${v}`,
      edges: `${base}/edges.bin${v}`,
      nodes_meta: `${base}/nodes_meta.json${v}`,
      clusters: `${base}/clusters.json${v}`,
      manifest: `${base}/manifest.json${v}`,
    },
  };
}

function stubGraph3dManifest() {
  return {
    source: 'stub',
    snapshot_key: 'stub',
    schema_version: 2,
    layout: { algorithm: 'stub' },
    stats: STUB_RESULTS.graph.stats,
    files: {},
    buffers: {
      nodes: { count: STUB_RESULTS.graph.nodes.length, array: 'float32', stride: 3 },
      edges: { count: STUB_RESULTS.graph.edges.length, array: 'uint32', stride: 3 },
    },
    nodes_meta: STUB_RESULTS.graph.nodes,
    edges: STUB_RESULTS.graph.edges,
    clusters: [],
  };
}

// Stub mode's export answer: a small file per format, no Python child.
function sendStubExport(res, format) {
  if (format === 'json') {
    const payload = JSON.stringify({
      generated_at: new Date().toISOString(),
      total: STUB_RESULTS.corpus.length,
      items: STUB_RESULTS.corpus,
    }, null, 2);
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Content-Disposition', 'attachment; filename="export_stub.json"');
    return res.status(200).send(payload);
  }
  if (format === 'bibtex') {
    const payload = '@article{stub_export,\n  title = {Stub Export}\n}\n';
    res.setHeader('Content-Type', 'application/x-bibtex; charset=utf-8');
    res.setHeader('Content-Disposition', 'attachment; filename="export_stub.bib"');
    return res.status(200).send(payload);
  }
  res.setHeader('Content-Type', 'application/zip');
  res.setHeader(
    'Content-Disposition',
    `attachment; filename="${format === 'bundle_zip' ? 'export_stub_bundle.zip' : 'export_stub_pdfs.zip'}"`
  );
  return res.status(200).send(EMPTY_ZIP_BUFFER);
}

function stubCorpusPage(stage) {
  const statuses = corpusStageStatuses(String(stage || ''));
  const items = statuses ? STUB_RESULTS.corpus.filter((item) => statuses.includes(item.status)) : STUB_RESULTS.corpus;
  return { items, total: STUB_RESULTS.corpus.length, stage_total: items.length, source: 'stub' };
}

function stubGraphNode(nodeId) {
  const node = STUB_RESULTS.graph.nodes.find((item) => String(item.id) === nodeId || String(item.work_id) === nodeId);
  return node ? { ...node, source: 'stub' } : null;
}

function emptyGraph3dPayload(source = 'api') {
  return {
    source,
    nodes: [],
    edges: [],
    clusters: [],
    stats: {
      node_count: 0,
      edge_count: 0,
      component_count: 0,
      cluster_count: 0,
      relationship_counts: { references: 0, cited_by: 0 },
      total_work_count: 0,
      shown_node_count: 0,
      max_nodes: 0,
      is_limited: false,
      area_coverage: { known: 0, total: 0 },
      region_coverage: { known: 0, total: 0 },
      top_areas: [],
      top_regions: [],
      top_countries: [],
    },
  };
}

function emptyGraph3dManifest(source = 'api') {
  const payload = emptyGraph3dPayload(source);
  return {
    source,
    snapshot_key: 'empty',
    schema_version: 2,
    layout: { algorithm: 'empty' },
    stats: payload.stats,
    files: {},
    buffers: {
      nodes: { count: 0, array: 'float32', stride: 3 },
      edges: { count: 0, array: 'uint32', stride: 3 },
    },
    nodes_meta: [],
    edges: [],
    clusters: [],
  };
}

function assertNoLegacyLibraryData(db) {
  if (isStubMode()) return;
  const hasWorksTable = tableExists(db, 'works');
  const worksCount = hasWorksTable ? tableRowCount(db, 'works') : 0;
  if (worksCount > 0) return;

  const legacyCounts = {
    no_metadata: tableRowCount(db, 'no_metadata'),
    with_metadata: tableRowCount(db, 'with_metadata'),
    downloaded_references: tableRowCount(db, 'downloaded_references'),
    to_download_references: tableRowCount(db, 'to_download_references'),
  };
  const legacyRows = Object.values(legacyCounts).reduce((sum, count) => sum + Number(count || 0), 0);
  if (legacyRows === 0) return;

  const present = Object.entries(legacyCounts)
    .filter(([, count]) => Number(count) > 0)
    .map(([name, count]) => `${name}=${count}`)
    .join(', ');

  throw new Error(
    `[migration] Legacy library data detected (${present}) but works is empty. ` +
    `Run backend/scripts/migrate_to_works.py first or start with a fresh database.`
  );
}

export function ensureAuthSchema(db) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS users (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      username TEXT NOT NULL UNIQUE,
      password_hash TEXT NOT NULL,
      email TEXT,
      email_verified_at TIMESTAMP,
      account_status TEXT NOT NULL DEFAULT 'active',
      invited_by_user_id INTEGER,
      invited_at TIMESTAMP,
      password_set_at TIMESTAMP,
      last_corpus_id INTEGER,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS corpora (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL,
      owner_user_id INTEGER NOT NULL,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS user_corpora (
      user_id INTEGER NOT NULL,
      corpus_id INTEGER NOT NULL,
      role TEXT DEFAULT 'viewer',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (user_id, corpus_id)
    );
    CREATE TABLE IF NOT EXISTS corpus_kantropos_assignments (
      corpus_id INTEGER PRIMARY KEY,
      target_id TEXT NOT NULL,
      target_name TEXT NOT NULL,
      target_path TEXT NOT NULL,
      updated_by_user_id INTEGER,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS auth_invite_tokens (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER NOT NULL,
      email TEXT NOT NULL,
      token_hash TEXT NOT NULL UNIQUE,
      expires_at TIMESTAMP NOT NULL,
      used_at TIMESTAMP,
      created_by_user_id INTEGER,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS password_reset_tokens (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER NOT NULL,
      email TEXT NOT NULL,
      token_hash TEXT NOT NULL UNIQUE,
      expires_at TIMESTAMP NOT NULL,
      used_at TIMESTAMP,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS works (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      title TEXT NOT NULL,
      authors TEXT,
      editors TEXT,
      year INTEGER,
      doi TEXT,
      normalized_doi TEXT,
      openalex_id TEXT,
      semantic_scholar_id TEXT,
      source TEXT,
      publisher TEXT,
      volume TEXT,
      issue TEXT,
      pages TEXT,
      type TEXT,
      url TEXT,
      open_access_url TEXT,
      isbn TEXT,
      issn TEXT,
      abstract TEXT,
      keywords TEXT,
      normalized_title TEXT,
      normalized_authors TEXT,
      metadata_status TEXT NOT NULL DEFAULT 'pending',
      metadata_source TEXT,
      metadata_error TEXT,
      metadata_updated_at TIMESTAMP,
      download_status TEXT NOT NULL DEFAULT 'not_requested',
      download_source TEXT,
      download_error TEXT,
      downloaded_at TIMESTAMP,
      metadata_claimed_by TEXT,
      metadata_claimed_at INTEGER,
      metadata_lease_expires_at INTEGER,
      metadata_attempt_count INTEGER NOT NULL DEFAULT 0,
      metadata_last_attempt_at INTEGER,
      download_claimed_by TEXT,
      download_claimed_at INTEGER,
      download_lease_expires_at INTEGER,
      download_attempt_count INTEGER NOT NULL DEFAULT 0,
      download_last_attempt_at INTEGER,
      file_path TEXT,
      file_checksum TEXT,
      origin_type TEXT,
      origin_key TEXT,
      source_pdf TEXT,
      run_id INTEGER,
      source_work_id INTEGER,
      relationship_type TEXT,
      referenced_work_ids TEXT,
      cited_by_api_url TEXT,
      crossref_json TEXT,
      openalex_json TEXT,
      bibtex_entry_json TEXT,
      status_notes TEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS corpus_works (
      corpus_id INTEGER NOT NULL,
      work_id INTEGER NOT NULL,
      added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (corpus_id, work_id)
    );
    -- Instance-wide external API / LLM configuration (spec lines 13 & 14).
    -- Values override the corresponding environment variables when set.
    CREATE TABLE IF NOT EXISTS app_settings (
      key TEXT PRIMARY KEY,
      value TEXT,
      updated_by_user_id INTEGER,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS ingest_source_metadata (
      corpus_id INTEGER NOT NULL DEFAULT 0,
      ingest_source TEXT NOT NULL,
      source_pdf TEXT,
      title TEXT,
      authors TEXT,
      year INTEGER,
      doi TEXT,
      source TEXT,
      publisher TEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (corpus_id, ingest_source)
    );
    CREATE TABLE IF NOT EXISTS daemon_heartbeat (
      daemon_name TEXT PRIMARY KEY,
      worker_id TEXT,
      status TEXT,
      details_json TEXT,
      last_seen_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS pipeline_jobs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      corpus_id INTEGER,
      job_type TEXT NOT NULL,
      status TEXT DEFAULT 'pending',
      parameters_json TEXT,
      result_json TEXT,
      worker_id TEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      started_at TIMESTAMP,
      finished_at TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS scraper_runs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      source_type TEXT NOT NULL,
      query_json TEXT,
      status TEXT NOT NULL DEFAULT 'pending',
      requested_by_user_id INTEGER,
      total_count INTEGER NOT NULL DEFAULT 0,
      downloaded_count INTEGER NOT NULL DEFAULT 0,
      failed_count INTEGER NOT NULL DEFAULT 0,
      error TEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      started_at TIMESTAMP,
      finished_at TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS scraper_artifacts (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      run_id INTEGER NOT NULL,
      source_type TEXT NOT NULL,
      source_id TEXT,
      title TEXT,
      date TEXT,
      year INTEGER,
      source_url TEXT,
      download_url TEXT,
      local_artifact_path TEXT,
      file_name TEXT,
      raw_metadata_json TEXT,
      bibtex_key TEXT,
      bibtex_entry TEXT,
      metadata_completeness TEXT,
      status TEXT NOT NULL DEFAULT 'pending',
      error TEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS scraper_apply_events (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      target_id TEXT NOT NULL,
      target_path TEXT NOT NULL,
      user_id INTEGER,
      artifact_ids_json TEXT,
      applied_count INTEGER NOT NULL DEFAULT 0,
      skipped_count INTEGER NOT NULL DEFAULT 0,
      error_count INTEGER NOT NULL DEFAULT 0,
      details_json TEXT,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    -- Who staged each uploaded file: only that user (or the admin) may import
    -- or extract it (FE-68). Rows are never pruned, like the staged files.
    CREATE TABLE IF NOT EXISTS staged_uploads (filename TEXT PRIMARY KEY, user_id INTEGER NOT NULL, created_at TEXT DEFAULT CURRENT_TIMESTAMP);
  `);
  if (tableExists(db, 'ingest_entries')) {
    ensureColumn(db, 'ingest_entries', 'corpus_id', 'INTEGER');
  }
  if (tableExists(db, 'pipeline_jobs')) {
    ensureColumn(db, 'pipeline_jobs', 'worker_id', 'TEXT');
    db.exec('CREATE INDEX IF NOT EXISTS idx_pipeline_jobs_status_finished ON pipeline_jobs(status, finished_at)');
  }
  if (tableExists(db, 'scraper_apply_events')) {
    ensureColumn(db, 'scraper_apply_events', 'generated_bib_path', 'TEXT');
    ensureColumn(db, 'scraper_apply_events', 'backup_bib_path', 'TEXT');
    ensureColumn(db, 'scraper_apply_events', 'draft_dir', 'TEXT');
  }
  if (tableExists(db, 'works')) {
    ensureColumn(db, 'works', 'open_access_url', 'TEXT');
    ensureColumn(db, 'works', 'referenced_work_ids', 'TEXT');
    ensureColumn(db, 'works', 'cited_by_api_url', 'TEXT');
  }
  ensureColumn(db, 'users', 'email', 'TEXT');
  ensureColumn(db, 'users', 'email_verified_at', 'TIMESTAMP');
  ensureColumn(db, 'users', 'account_status', "TEXT NOT NULL DEFAULT 'active'");
  ensureColumn(db, 'users', 'invited_by_user_id', 'INTEGER');
  ensureColumn(db, 'users', 'invited_at', 'TIMESTAMP');
  ensureColumn(db, 'users', 'password_set_at', 'TIMESTAMP');
  // corpus_works' PRIMARY KEY (corpus_id, work_id) covers lookups by corpus_id and (corpus_id, work_id).
  // An old works table may predate the lease columns idx_works_state covers.
  ensureColumn(db, 'works', 'metadata_lease_expires_at', 'INTEGER');
  ensureColumn(db, 'works', 'download_lease_expires_at', 'INTEGER');
  db.exec(`CREATE INDEX IF NOT EXISTS idx_works_state ON works(download_status, metadata_status, metadata_lease_expires_at, download_lease_expires_at);`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_works_year_id ON works(year, id);`);
  // The corpus list's precomputed sort/search keys and their invalidation
  // triggers; index.js starts the background refresh that fills them.
  ensureWorkSortKeys(db);
  // The graph node lookup's identifier indexes, same DDL as WORKS_INDEXES in
  // db_manager.py (no-ops on a Python-initialised database). On a Node-only
  // database with duplicate identifiers the unique index cannot be built: boot
  // continues and those lookups scan until the duplicates are merged.
  const worksColumns = new Set(listTableColumns(db, 'works'));
  for (const [index, column, ddl] of [
    [
      'idx_works_openalex_id',
      'openalex_id',
      "CREATE UNIQUE INDEX IF NOT EXISTS idx_works_openalex_id ON works(openalex_id) WHERE openalex_id IS NOT NULL AND openalex_id != ''",
    ],
    [
      'idx_works_normalized_doi',
      'normalized_doi',
      "CREATE UNIQUE INDEX IF NOT EXISTS idx_works_normalized_doi ON works(normalized_doi) WHERE normalized_doi IS NOT NULL AND normalized_doi != ''",
    ],
  ]) {
    if (!worksColumns.has(column)) continue;
    try {
      db.exec(ddl);
    } catch (error) {
      if (error?.code !== 'SQLITE_CONSTRAINT_UNIQUE') throw error;
      console.error(`[schema] ${index} not created: duplicate values in works.${column}; ${column} lookups scan until the duplicates are merged`);
    }
  }
  db.exec(`CREATE INDEX IF NOT EXISTS idx_corpus_works_added ON corpus_works(corpus_id, added_at, work_id);`);
  for (const name of [
    'idx_corpus_works_lookup',
    'idx_corpus_works_corpus',
    'idx_work_aliases_norm_title',
    'idx_work_aliases_owner',
    'idx_search_results_run',
  ]) {
    db.exec(`DROP INDEX IF EXISTS ${name};`);
  }
  // The indexes the dropped alias/search-result duplicates gave way to (same
  // DDL as WORKS_INDEXES in db_manager.py); these tables belong to the Python side.
  if (tableExists(db, 'work_aliases')) {
    db.exec(`CREATE INDEX IF NOT EXISTS idx_work_aliases_title ON work_aliases(normalized_alias_title);`);
    db.exec(`CREATE INDEX IF NOT EXISTS idx_work_aliases_work ON work_aliases(work_table, work_id);`);
  }
  if (tableExists(db, 'search_results')) {
    db.exec(`CREATE INDEX IF NOT EXISTS idx_search_results_run_openalex ON search_results(search_run_id, openalex_id);`);
    // Duplicate merges repoint search_results.work_id; without this index each merge scans the table.
    ensureColumn(db, 'search_results', 'work_id', 'INTEGER');
    db.exec(`CREATE INDEX IF NOT EXISTS idx_search_results_work ON search_results(work_id);`);
  }
  db.exec(`CREATE INDEX IF NOT EXISTS idx_corpus_kantropos_assignments_target ON corpus_kantropos_assignments(target_id);`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_scraper_runs_created ON scraper_runs(created_at DESC, id DESC);`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_scraper_artifacts_run ON scraper_artifacts(run_id, id);`);
  db.exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_users_email_unique ON users(email COLLATE NOCASE) WHERE email IS NOT NULL;`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_auth_invite_tokens_user ON auth_invite_tokens(user_id, used_at, expires_at);`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_password_reset_tokens_user ON password_reset_tokens(user_id, used_at, expires_at);`);
  db.prepare("UPDATE users SET account_status = 'active' WHERE account_status IS NULL OR TRIM(account_status) = ''").run();
}

function bootstrapDefaultCorpus(db, authConfig = resolveAuthConfig()) {
  const admin = db
    .prepare('SELECT id, last_corpus_id, password_hash FROM users WHERE username = ?')
    .get(authConfig.adminUsername);
  let adminId = admin?.id;
  // The bootstrap admin's password is sourced from RAG_ADMIN_PASSWORD. Keep the
  // stored hash in sync with the env on every startup so the documented
  // credentials always work (after the env changes, or after the DB is rebuilt).
  // NOTE: this makes the env authoritative for the bootstrap admin — a password
  // set for it via the UI is reset to RAG_ADMIN_PASSWORD on the next restart.
  // A stored hash that already matches is left alone (no rehash, no write).
  // Synchronous on purpose: this runs before the server listens.
  if (!adminId) {
    const hash = bcrypt.hashSync(authConfig.adminPassword, 10);
    const result = db
      .prepare('INSERT OR IGNORE INTO users (username, password_hash) VALUES (?, ?)')
      .run(authConfig.adminUsername, hash);
    if (result.changes === 0) {
      adminId = db.prepare('SELECT id FROM users WHERE username = ?').get(authConfig.adminUsername)?.id;
    } else {
      adminId = result.lastInsertRowid;
    }
  } else {
    let matches = false;
    try {
      matches = Boolean(admin.password_hash) && bcrypt.compareSync(authConfig.adminPassword, admin.password_hash);
    } catch {
      matches = false;
    }
    if (!matches) {
      const hash = bcrypt.hashSync(authConfig.adminPassword, 10);
      db.prepare('UPDATE users SET password_hash = ? WHERE id = ?').run(hash, adminId);
    }
  }

  let corpus = db
    .prepare('SELECT id FROM corpora WHERE owner_user_id = ? ORDER BY id LIMIT 1')
    .get(adminId);
  if (!corpus) {
    const result = db
      .prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)')
      .run(defaultCorpusNameForUsername(authConfig.adminUsername), adminId);
    corpus = { id: result.lastInsertRowid };
  }

  db.prepare(
    "INSERT OR IGNORE INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, 'owner')"
  ).run(adminId, corpus.id);

  if (!admin?.last_corpus_id) {
    db.prepare('UPDATE users SET last_corpus_id = ? WHERE id = ?').run(corpus.id, adminId);
  }

  return corpus.id;
}

function cleanupInvitedUser(db, userId) {
  if (!Number.isFinite(Number(userId)) || Number(userId) <= 0) return;
  const ownedCorpusRows = db
    .prepare('SELECT id FROM corpora WHERE owner_user_id = ?')
    .all(Number(userId));

  const tx = db.transaction(() => {
    db.prepare('DELETE FROM auth_invite_tokens WHERE user_id = ?').run(Number(userId));
    db.prepare('DELETE FROM password_reset_tokens WHERE user_id = ?').run(Number(userId));
    db.prepare('DELETE FROM user_corpora WHERE user_id = ?').run(Number(userId));
    for (const row of ownedCorpusRows) {
      const corpusId = Number(row.id);
      db.prepare('DELETE FROM corpus_kantropos_assignments WHERE corpus_id = ?').run(corpusId);
      db.prepare('DELETE FROM user_corpora WHERE corpus_id = ?').run(corpusId);
      db.prepare('DELETE FROM corpora WHERE id = ?').run(corpusId);
    }
    db.prepare("DELETE FROM users WHERE id = ? AND account_status = 'invited'").run(Number(userId));
  });

  tx();
}

function migrateExistingToCorpus(db, corpusId) {
  if (tableExists(db, 'ingest_entries')) {
    db.prepare('UPDATE ingest_entries SET corpus_id = ? WHERE corpus_id IS NULL').run(corpusId);
  }
}

// Rows keyed to a corpus that no longer exists. They come from corpora deleted
// before the delete route cleaned every table, and from work that lands after a
// corpus is removed (a background extraction finishing, say). They are
// invisible in the UI but accumulate forever, so sweep them at startup. Only
// tables with a corpus_id column are swept; see the note on search runs below.
const CORPUS_SCOPED_TABLES = [
  'ingest_entries',
  'ingest_source_metadata',
  'corpus_works',
  'corpus_items',
  'pipeline_jobs',
  'corpus_kantropos_assignments',
  'search_run_corpora',
  'seed_sources_hidden',
  'seed_candidates_dismissed',
  'seed_candidates_in_corpus',
];

export function pruneOrphanedCorpusRows(db) {
  if (!tableExists(db, 'corpora')) return {};
  const removed = {};
  for (const table of CORPUS_SCOPED_TABLES) {
    if (!tableExists(db, table)) continue;
    const result = db
      // corpus_id 0 is the schema default and the fallback some write paths
      // still use when no corpus is known; it is legacy, not an orphan.
      .prepare(`DELETE FROM ${table} WHERE corpus_id > 0 AND corpus_id NOT IN (SELECT id FROM corpora)`)
      .run();
    if (result.changes > 0) removed[table] = result.changes;
  }
  // Deliberately no search_runs / search_results here: an unregistered run
  // cannot be told apart from one that predates registration, and works keep
  // run_id pointers into them for provenance. Only the delete route removes
  // runs, and only the ones registered to the corpus being deleted.
  return removed;
}

// Background keyword-search runs: PID handles for runs currently in flight,
// keyed by search_runs.id, so the cancel route can signal them. Exported so
// tests can assert on registration/cleanup without a real Python process.
export const activeSearchRuns = new Map();

function searchWarnThreshold() {
  const raw = appSettingsEnv().RAG_FEEDER_SEARCH_WARN_THRESHOLD || process.env.RAG_FEEDER_SEARCH_WARN_THRESHOLD || '';
  const parsed = Number(raw);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : 100000;
}

// Runs left in status='running' from before this backend process started
// (e.g. a restart mid-search) can never finish — no child process is coming
// back to update them. Mark them failed so the UI stops polling them.
export function markOrphanedSearchRuns(db, startedAtIso) {
  if (!tableExists(db, 'search_runs')) return 0;
  const cols = db.prepare('PRAGMA table_info(search_runs)').all().map((c) => c.name);
  if (!cols.includes('status')) return 0;
  // created_at is SQLite CURRENT_TIMESTAMP ('YYYY-MM-DD HH:MM:SS'); startedAtIso
  // is a JS ISO string ('...T...Z'). A bare string comparison is only right by
  // accident, so normalize both sides through datetime(), which parses either.
  const result = db
    .prepare(`UPDATE search_runs SET status = 'failed', error = 'backend restarted', finished_at = CURRENT_TIMESTAMP
              WHERE status = 'running' AND datetime(created_at) < datetime(?)`)
    .run(startedAtIso);
  return result.changes;
}

// The search child owns its own row: it marks the run done/failed/cancelled
// before exiting. When it dies without running those handlers the row stays
// 'running' with no process behind it, so the parent settles it here.
export function finalizeDeadSearchRun(db, runId, error) {
  if (!Number.isFinite(Number(runId))) return false;
  try {
    if (!tableExists(db, 'search_runs')) return false;
    const cols = db.prepare('PRAGMA table_info(search_runs)').all().map((c) => c.name);
    if (!cols.includes('status')) return false;
    const reason = String(error?.message || error || 'no exit status').slice(0, 200);
    const result = db
      .prepare(`UPDATE search_runs SET status = 'failed', error = ?, finished_at = CURRENT_TIMESTAMP
                 WHERE id = ? AND status = 'running'`)
      .run(`search process exited (${reason})`, Number(runId));
    return result.changes > 0;
  } catch (dbError) {
    console.error('[search] Could not settle a dead search run:', dbError?.message || dbError);
    return false;
  }
}

function pruneStaleCorpusItems(db) {
  if (!tableExists(db, 'works') || !tableExists(db, 'corpus_works')) return;
  db.exec(
    `DELETE FROM corpus_works
      WHERE NOT EXISTS (
        SELECT 1 FROM works w
         WHERE w.id = corpus_works.work_id
      )`
  );
}

function defaultCorpusNameForUsername(username) {
  const base = String(username || '').trim() || 'User';
  const suffix = base.endsWith('s') ? "' Default Corpus" : "'s Default Corpus";
  return `${base}${suffix}`;
}

function listCorporaForUser(db, userId) {
  return db
    .prepare(
      `SELECT c.id, c.name, c.owner_user_id, owner.username AS owner_username, uc.role, c.created_at
       FROM corpora c
       JOIN user_corpora uc ON uc.corpus_id = c.id
       LEFT JOIN users owner ON owner.id = c.owner_user_id
       WHERE uc.user_id = ?
       ORDER BY c.created_at DESC, c.id DESC`
    )
    .all(userId);
}

function getCorpusRoleForUser(db, userId, corpusId) {
  if (!userId || !corpusId) return null;
  return cachedStatement(db, 'SELECT role FROM user_corpora WHERE user_id = ? AND corpus_id = ?')
    .get(userId, corpusId)?.role;
}

// Positive integer corpus id (numeric strings accepted, as route params arrive
// as strings), else null.
function normalizeCorpusId(corpusId) {
  if (typeof corpusId !== 'number' && typeof corpusId !== 'string') return null;
  if (typeof corpusId === 'string' && !/^\d+$/.test(corpusId.trim())) return null;
  const n = Number(corpusId);
  return Number.isInteger(n) && n > 0 ? n : null;
}

// The one corpus-access rule: the admin passes every check on an existing
// corpus, everyone else needs a current user_corpora row. Invalid ids never pass.
export function resolveCorpusRole(db, user, corpusId, authConfig = resolveAuthConfig()) {
  const id = normalizeCorpusId(corpusId);
  if (!user || !id) return null;
  if (isAdminUser(user, authConfig)) {
    return cachedStatement(db, 'SELECT 1 FROM corpora WHERE id = ?').get(id) ? 'admin' : null;
  }
  return getCorpusRoleForUser(db, user.id, id) || null;
}

// Re-validates users.last_corpus_id against current membership: keeps it while
// it is still accessible, else falls back to the newest membership, else null.
// A changed value is persisted.
export function ensureLastCorpus(db, user, authConfig = resolveAuthConfig()) {
  const stored = user?.last_corpus_id || null;
  if (stored && resolveCorpusRole(db, user, stored, authConfig)) return stored;
  const next = cachedStatement(
    db,
    'SELECT corpus_id FROM user_corpora WHERE user_id = ? ORDER BY created_at DESC, corpus_id DESC LIMIT 1'
  ).get(user.id)?.corpus_id || null;
  if (next !== stored) {
    cachedStatement(db, 'UPDATE users SET last_corpus_id = ? WHERE id = ?').run(next, user.id);
  }
  return next;
}

function getKantroposTargetById(targetId) {
  return KANTROPOS_TARGETS.find((target) => String(target.id) === String(targetId)) || null;
}

// path -> { mtimeMs, size, count }. Bounded by the configured Kantropos targets.
const bibEntryCountMemo = new Map();
// `${path}\0${mtimeMs}\0${size}` -> the in-flight read, so concurrent cold
// requests for the same file version share one read.
const bibEntryCountReads = new Map();
// path -> the fingerprint whose read failure was last logged, so a file that
// stays unreadable is logged once per version, not on every request.
const bibEntryCountWarned = new Map();

// Reads and counts through one handle. The fingerprint is the handle's own stat,
// so the stored count always belongs to the version that was read, even when
// the file is atomically replaced after the caller's stat of the path. Only a
// successful read is stored.
async function readBibEntryCount(filePath, fingerprint = '') {
  let handle = null;
  try {
    handle = await fs.promises.open(filePath, 'r');
    const stats = await handle.stat();
    const content = await handle.readFile('utf8');
    const matches = content.match(/@[A-Za-z]+\s*\{/g);
    const count = Array.isArray(matches) ? matches.length : 0;
    bibEntryCountMemo.set(filePath, { mtimeMs: stats.mtimeMs, size: stats.size, count });
    bibEntryCountWarned.delete(filePath);
    return count;
  } catch (error) {
    if (error?.code !== 'ENOENT' && bibEntryCountWarned.get(filePath) !== fingerprint) {
      bibEntryCountWarned.set(filePath, fingerprint);
      console.warn('[kantropos] metadata.bib count failed', filePath, error?.code || error?.message || error);
    }
    return null;
  } finally {
    if (handle) await handle.close().catch(() => {});
  }
}

// Counts the entries of a metadata.bib. `stats` is the caller's stat of the path:
// a memo entry with the same mtimeMs and size is reused without a read. A failed
// read answers null and is retried next time.
async function countBibEntriesInFile(filePath, stats) {
  const cached = stats ? bibEntryCountMemo.get(filePath) : null;
  if (cached && cached.mtimeMs === stats.mtimeMs && cached.size === stats.size) return cached.count;
  const key = stats ? `${filePath}\0${stats.mtimeMs}\0${stats.size}` : `${filePath}\0`;
  let read = bibEntryCountReads.get(key);
  if (!read) {
    read = readBibEntryCount(filePath, key).finally(() => bibEntryCountReads.delete(key));
    bibEntryCountReads.set(key, read);
  }
  return read;
}

function parseBibtexKeys(content) {
  const keys = new Set();
  const regex = /@[A-Za-z]+\s*\{\s*([^,\s]+)\s*,/g;
  let match;
  while ((match = regex.exec(String(content || ''))) !== null) {
    keys.add(String(match[1] || '').trim());
  }
  return keys;
}

function escapeBibtexValue(value) {
  return String(value ?? '')
    .replace(/\r?\n/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .replace(/[{}]/g, (ch) => `\\${ch}`);
}

function scraperSourceDir(sourceType) {
  return String(sourceType || '') === 'expert_groups' ? 'expert_groups' : 'eurlex';
}

function bibtexFileKind(fileName) {
  const ext = path.extname(String(fileName || '')).toLowerCase();
  if (ext === '.html' || ext === '.htm') return 'HTML';
  if (ext === '.pdf') return 'PDF';
  return ext ? ext.slice(1).toUpperCase() : 'FILE';
}

function buildScraperBibtexEntry(artifact, relativeFilePath) {
  const sourceType = String(artifact?.source_type || '').trim();
  const key = String(artifact?.bibtex_key || '').trim();
  const title = String(artifact?.title || '').trim() || (
    sourceType === 'expert_groups' ? 'Untitled expert group document' : 'Untitled EUR-Lex document'
  );
  const fields = {
    title,
    url: artifact?.source_url || artifact?.download_url || '',
    file: `${relativeFilePath}:${bibtexFileKind(relativeFilePath)}`,
    source: sourceType,
  };
  if (artifact?.year) fields.year = String(artifact.year);
  if (artifact?.date) fields.date = String(artifact.date);
  if (sourceType === 'eurlex') {
    fields.institution = 'European Union';
    if (artifact?.source_id) fields.celex = String(artifact.source_id);
  } else {
    fields.institution = 'European Commission';
    try {
      const raw = JSON.parse(artifact?.raw_metadata_json || '{}');
      if (raw?.expert_group_id) fields.group_id = String(raw.expert_group_id);
      if (raw?.group_title) fields.group_title = String(raw.group_title);
      if (raw?.meeting_url) fields.meeting_url = String(raw.meeting_url);
    } catch {
      // Keep the generated BibTeX minimal when raw sidecar data is malformed.
    }
  }

  const entries = Object.entries(fields)
    .filter(([, value]) => String(value ?? '').trim())
    .map(([name, value]) => `  ${name} = {{${escapeBibtexValue(value)}}}`);
  return [`@misc{${key},`, entries.join(',\n'), '}'].filter(Boolean).join('\n');
}

function safeTimestampForFilename() {
  return new Date().toISOString().replace(/[:.]/g, '-');
}

function ensureInsideDirectory(baseDir, candidatePath) {
  const resolvedBase = path.resolve(String(baseDir || ''));
  const resolvedCandidate = path.resolve(String(candidatePath || ''));
  return resolvedCandidate === resolvedBase || resolvedCandidate.startsWith(`${resolvedBase}${path.sep}`);
}

function appendBibtexEntries(existingBib, appendedEntries) {
  const base = String(existingBib || '');
  const entries = Array.isArray(appendedEntries) ? appendedEntries.filter(Boolean) : [];
  if (entries.length === 0) return base;
  const prefix = base && !base.endsWith('\n') ? '\n\n' : base ? '\n' : '';
  return `${base}${prefix}${entries.join('\n\n')}\n`;
}

function mapScraperRunRow(row) {
  return {
    id: Number(row.id),
    source_type: row.source_type,
    query: parseJson(row.query_json, {}),
    status: row.status,
    requested_by_user_id: row.requested_by_user_id == null ? null : Number(row.requested_by_user_id),
    total_count: Number(row.total_count || 0),
    downloaded_count: Number(row.downloaded_count || 0),
    failed_count: Number(row.failed_count || 0),
    error: row.error || '',
    created_at: row.created_at || '',
    started_at: row.started_at || '',
    finished_at: row.finished_at || '',
  };
}

function mapScraperArtifactRow(row) {
  return {
    id: Number(row.id),
    run_id: Number(row.run_id),
    source_type: row.source_type,
    source_id: row.source_id || '',
    title: row.title || '',
    date: row.date || '',
    year: row.year == null ? null : Number(row.year),
    source_url: row.source_url || '',
    download_url: row.download_url || '',
    local_artifact_path: row.local_artifact_path || '',
    file_name: row.file_name || '',
    raw_metadata: parseJson(row.raw_metadata_json, {}),
    bibtex_key: row.bibtex_key || '',
    bibtex_entry: row.bibtex_entry || '',
    metadata_completeness: row.metadata_completeness || '',
    status: row.status || '',
    error: row.error || '',
    created_at: row.created_at || '',
    updated_at: row.updated_at || '',
  };
}

// target id -> assigned corpora, one synchronous read.
function readKantroposAssignmentsByTarget(db) {
  const assignmentRows = tableExists(db, 'corpus_kantropos_assignments')
    ? db
        .prepare(
          `SELECT a.target_id, a.corpus_id, c.name AS corpus_name, c.owner_user_id, u.username AS owner_username,
                  uc.role, a.updated_at
           FROM corpus_kantropos_assignments a
           JOIN corpora c ON c.id = a.corpus_id
           LEFT JOIN users u ON u.id = c.owner_user_id
           LEFT JOIN user_corpora uc ON uc.corpus_id = c.id AND uc.user_id = c.owner_user_id
           ORDER BY LOWER(c.name), c.id`
        )
        .all()
    : [];

  return assignmentRows.reduce((map, row) => {
    const key = String(row.target_id || '').trim();
    if (!key) return map;
    const next = map.get(key) || [];
    next.push({
      corpus_id: Number(row.corpus_id),
      corpus_name: String(row.corpus_name || '').trim() || `Corpus ${row.corpus_id}`,
      owner_user_id: Number(row.owner_user_id || 0) || null,
      owner_username: String(row.owner_username || '').trim(),
      role: String(row.role || '').trim() || 'owner',
      updated_at: String(row.updated_at || '').trim(),
    });
    map.set(key, next);
    return map;
  }, new Map());
}

// With targetId only that target is stat'ed and counted (the browse passes its
// own, with the assignments read in its snapshot). Filesystem probes are async.
async function listKantroposCorporaOverview(db, { targetId, assignmentsByTarget = readKantroposAssignmentsByTarget(db) } = {}) {
  const targets =
    targetId === undefined || targetId === null
      ? KANTROPOS_TARGETS
      : KANTROPOS_TARGETS.filter((target) => String(target.id) === String(targetId));
  return Promise.all(targets.map(async (target) => {
    const targetPath = String(target.path || '').trim();
    const statOrNull = (filePath) => (filePath ? boundedStat(filePath) : Promise.resolve(null));
    const metadataBibPath = targetPath ? path.join(targetPath, 'metadata.bib') : '';
    // existsSync semantics: any entry that stats counts as existing.
    const [directoryStats, metadataBibStats] = await Promise.all([statOrNull(targetPath), statOrNull(metadataBibPath)]);
    const directoryExists = Boolean(directoryStats);
    const metadataBibExists = Boolean(metadataBibStats);
    const metadataBibSize = metadataBibStats ? Number(metadataBibStats.size || 0) : null;
    const metadataBibModifiedAt = metadataBibStats?.mtime?.toISOString?.() || '';
    const assignments = assignmentsByTarget.get(String(target.id)) || [];
    return {
      ...target,
      directory_exists: directoryExists,
      metadata_bib_exists: metadataBibExists,
      metadata_bib_path: metadataBibExists ? metadataBibPath : '',
      metadata_bib_size: metadataBibSize,
      metadata_bib_modified_at: metadataBibModifiedAt,
      metadata_entry_count: metadataBibExists ? await countBibEntriesInFile(metadataBibPath, metadataBibStats) : null,
      assignment_count: assignments.length,
      assigned_corpora: assignments,
    };
  }));
}

function graphNodeIdFromWorkRow(data) {
  return normalizeOpenAlexId(data?.openalex_id) || normalizeDoi(data?.doi) || `work:${Number(data?.id)}`;
}

function mapWorkRowToBrowserItem(data, extra = {}) {
  return {
    id: Number(data?.id),
    work_id: Number(data?.id),
    graph_node_id: graphNodeIdFromWorkRow(data),
    title: data?.title || '',
    authors: data?.authors || '',
    year: data?.year ?? null,
    type: data?.type || '',
    source: data?.origin_key || data?.source_pdf || data?.metadata_source || data?.source || '',
    status: workStatus(data?.metadata_status, data?.download_status),
    metadata_status: data?.metadata_status || '',
    download_status: data?.download_status || '',
    doi: data?.doi || null,
    openalex_id: data?.openalex_id || null,
    file_path: data?.file_path || null,
    source_work_id: data?.source_work_id ?? null,
    relationship_type: data?.relationship_type || null,
    ...extra,
  };
}

function buildKantroposGraphPayload(db, currentItems = [], pendingItems = []) {
  const nodeById = new Map();
  const workIdToNodeId = new Map();

  const addNode = (item, upstreamState) => {
    const nodeId = String(item?.graph_node_id || '').trim();
    if (!nodeId) return;
    const workId = Number(item?.work_id || item?.id);
    if (Number.isFinite(workId) && workId > 0) {
      workIdToNodeId.set(workId, nodeId);
      workIdToNodeId.set(String(workId), nodeId);
    }
    const sourceCorpora = Array.isArray(item?.source_corpora) ? item.source_corpora : [];
    const existing = nodeById.get(nodeId);
    if (existing) {
      existing.upstream_state = existing.upstream_state === upstreamState ? upstreamState : 'both';
      existing.source_corpora = [
        ...existing.source_corpora,
        ...sourceCorpora.filter(
          (sourceCorpus) => !existing.source_corpora.some((entry) => Number(entry.id) === Number(sourceCorpus.id))
        ),
      ];
      existing.source_corpora_count = existing.source_corpora.length;
      return;
    }
    nodeById.set(nodeId, {
      id: nodeId,
      work_id: Number.isFinite(workId) && workId > 0 ? workId : null,
      title: item?.title || 'Untitled',
      year: item?.year ?? null,
      type: item?.type || '',
      status: item?.status || '',
      upstream_state: upstreamState,
      source: item?.source || '',
      doi: item?.doi || null,
      openalex_id: item?.openalex_id || null,
      source_corpora: sourceCorpora,
      source_corpora_count: Number(item?.source_corpora_count || sourceCorpora.length || 0),
      source_work_id: item?.source_work_id ?? null,
      relationship_type: item?.relationship_type || null,
    });
  };

  for (const item of currentItems || []) addNode(item, 'current');
  for (const item of pendingItems || []) addNode(item, 'pending');

  const allowedNodeIds = new Set(nodeById.keys());
  const edges = [];
  const edgeSet = new Set();
  const addEdge = (source, target, relationshipType = 'references') => {
    const sourceId = String(source || '').trim();
    const targetId = String(target || '').trim();
    if (!sourceId || !targetId || sourceId === targetId) return;
    if (!allowedNodeIds.has(sourceId) || !allowedNodeIds.has(targetId)) return;
    const relationship = String(relationshipType || 'references').trim() || 'references';
    const key = `${sourceId}\u0000${targetId}\u0000${relationship}`;
    if (edgeSet.has(key)) return;
    edgeSet.add(key);
    edges.push({ source: sourceId, target: targetId, relationship_type: relationship });
  };

  if (tableExists(db, 'citation_edges') && allowedNodeIds.size > 0) {
    // Only the edges among the nodes, through the UNIQUE(source_id, target_id, ...)
    // autoindex. Stored endpoints are compared exactly, so a padded one no longer
    // matches, and the edge order follows the index (graph.edges is a set).
    const allowed = JSON.stringify([...allowedNodeIds]);
    const rows = db
      .prepare(
        `SELECT source_id, target_id, relationship_type FROM citation_edges
         WHERE source_id IN (SELECT value FROM json_each(?)) AND target_id IN (SELECT value FROM json_each(?))`
      )
      .all(allowed, allowed);
    for (const row of rows) {
      addEdge(row.source_id, row.target_id, row.relationship_type);
    }
  }

  for (const node of nodeById.values()) {
    const targetId = node.id;
    const sourceWorkId = node.source_work_id;
    let sourceId = null;
    if (sourceWorkId !== null && sourceWorkId !== undefined && sourceWorkId !== '') {
      sourceId = workIdToNodeId.get(Number(sourceWorkId)) || workIdToNodeId.get(String(sourceWorkId));
      sourceId = sourceId || normalizeOpenAlexId(sourceWorkId) || normalizeDoi(sourceWorkId);
    }
    addEdge(sourceId, targetId, node.relationship_type || 'references');
  }

  const relationshipCounts = edges.reduce(
    (counts, edge) => {
      const relationship = edge.relationship_type === 'cited_by' ? 'cited_by' : 'references';
      counts[relationship] += 1;
      return counts;
    },
    { references: 0, cited_by: 0 }
  );

  return {
    nodes: [...nodeById.values()],
    edges,
    stats: {
      node_count: nodeById.size,
      edge_count: edges.length,
      relationship_counts: relationshipCounts,
    },
  };
}

function listAssignedCorporaForKantroposTarget(db, targetId) {
  if (!tableExists(db, 'corpus_kantropos_assignments')) return [];
  return db
    .prepare(
      `SELECT c.id, c.name, c.owner_user_id, u.username AS owner_username, a.updated_at
       FROM corpus_kantropos_assignments a
       JOIN corpora c ON c.id = a.corpus_id
       LEFT JOIN users u ON u.id = c.owner_user_id
       WHERE a.target_id = ?
       ORDER BY LOWER(c.name), c.id`
    )
    .all(String(targetId || ''))
    .map((row) => ({
      id: Number(row.id),
      name: String(row.name || '').trim() || `Corpus ${row.id}`,
      owner_user_id: Number(row.owner_user_id || 0) || null,
      owner_username: String(row.owner_username || '').trim(),
      updated_at: String(row.updated_at || '').trim(),
      downloaded_count: 0,
      pending_count: 0,
    }));
}

function listImportedKantroposWorkItemCount(db, target) {
  const metadataBibPath = String(path.join(String(target?.path || ''), 'metadata.bib'));
  return Number(
    db
      .prepare(
        `SELECT COUNT(*) AS count
         FROM works
         WHERE origin_type = 'bibtex_import'
           AND origin_key = ?`
      )
      .get(metadataBibPath)?.count || 0
  );
}

function listImportedKantroposWorkIdSet(db, target) {
  const metadataBibPath = String(path.join(String(target?.path || ''), 'metadata.bib'));
  const rows = db
    .prepare(
      `SELECT id
       FROM works
       WHERE origin_type = 'bibtex_import'
         AND origin_key = ?`
    )
    .all(metadataBibPath);
  return new Set(rows.map((row) => Number(row.id)).filter((value) => Number.isFinite(value) && value > 0));
}

function listImportedKantroposWorkItems(db, target, limit = null) {
  const metadataBibPath = String(path.join(String(target?.path || ''), 'metadata.bib'));
  const normalizedLimit = Number.isFinite(Number(limit)) && Number(limit) > 0 ? Math.max(1, Math.min(500, Number(limit))) : null;
  const statement = normalizedLimit
    ? db.prepare(
        `SELECT *
         FROM works
         WHERE origin_type = 'bibtex_import'
           AND origin_key = ?
         ORDER BY COALESCE(year, 0) DESC, id DESC
         LIMIT ?`
      )
    : db
    .prepare(
      `SELECT *
       FROM works
       WHERE origin_type = 'bibtex_import'
         AND origin_key = ?
       ORDER BY COALESCE(year, 0) DESC, id DESC`
    );
  const rows = normalizedLimit ? statement.all(metadataBibPath, normalizedLimit) : statement.all(metadataBibPath);
  return rows.map((row) => mapWorkRowToBrowserItem(row));
}

// Two passes in one read transaction (a savepoint inside the browse's
// snapshot transaction), so a worker commit in between cannot make
// the summary and the page disagree. Pass 1 reads only ids, paths and corpora of
// every downloaded work of the assigned corpora and counts them; pass 2 reads the
// full rows of the first pendingLimit pending works. Synchronous; the file
// probes run later, in probePendingKantroposWorkItems.
function readPendingKantroposWorkRows(db, targetId, importedWorkIdSet, pendingLimit) {
  const pendingCountByCorpus = new Map();
  const downloadedCountByCorpus = new Map();
  // work id -> file_path, in page order.
  const pendingFiles = new Map();
  if (!tableExists(db, 'corpus_kantropos_assignments')) {
    return { pendingFiles, pageRows: [], pendingCountByCorpus, downloadedCountByCorpus };
  }
  const target = String(targetId || '');
  const pageRows = db.transaction(() => {
    const rows = db
      .prepare(
        `SELECT w.id, w.file_path, cw.corpus_id
         FROM works w
         JOIN corpus_works cw ON cw.work_id = w.id
         JOIN corpus_kantropos_assignments a ON a.corpus_id = cw.corpus_id
         JOIN corpora c ON c.id = cw.corpus_id
         LEFT JOIN users u ON u.id = c.owner_user_id
         WHERE a.target_id = ?
           AND w.download_status = 'downloaded'
         ORDER BY COALESCE(w.year, 0) DESC, w.id DESC`
      )
      .all(target);
    for (const row of rows) {
      // Each (corpus_id, work_id) pair is unique, so a plain count is distinct.
      const corpusId = Number(row.corpus_id);
      downloadedCountByCorpus.set(corpusId, (downloadedCountByCorpus.get(corpusId) || 0) + 1);
      const workId = Number(row.id);
      if (!Number.isFinite(workId) || workId <= 0) continue;
      if (importedWorkIdSet.size > 0 && importedWorkIdSet.has(workId)) continue;
      pendingCountByCorpus.set(corpusId, (pendingCountByCorpus.get(corpusId) || 0) + 1);
      if (!pendingFiles.has(workId)) pendingFiles.set(workId, row.file_path);
    }
    const pageIds = [...pendingFiles.keys()].slice(0, pendingLimit);
    if (!pageIds.length) return [];
    return db
      .prepare(
        `SELECT w.*, c.id AS corpus_id, c.name AS corpus_name, u.username AS owner_username
         FROM works w
         JOIN corpus_works cw ON cw.work_id = w.id
         JOIN corpus_kantropos_assignments a ON a.corpus_id = cw.corpus_id
         JOIN corpora c ON c.id = cw.corpus_id
         LEFT JOIN users u ON u.id = c.owner_user_id
         WHERE a.target_id = ?
           AND w.download_status = 'downloaded'
           AND w.id IN (SELECT value FROM json_each(?))
         ORDER BY COALESCE(w.year, 0) DESC, w.id DESC, LOWER(c.name), c.id`
      )
      .all(target, JSON.stringify(pageIds));
  })();
  return { pendingFiles, pageRows, pendingCountByCorpus, downloadedCountByCorpus };
}

// The pending items of a read, after the read transaction: each distinct work's
// file is probed asynchronously (shared, capped and cached by probeUpstreamFile).
async function probePendingKantroposWorkItems({ pendingFiles, pageRows, pendingCountByCorpus, downloadedCountByCorpus }, importedWorkIdSet) {
  // upstream_update.py skips works whose PDF is not physically present, so a
  // status-only count promises more than actually reaches the RAG (spec 24).
  // Flag rather than hide them: they stay visible and in the graph, but do
  // not count towards the "N pending" promise.
  const missingFileWorkIds = new Set();
  await Promise.all(
    [...pendingFiles].map(async ([workId, filePath]) => {
      if (!(await probeUpstreamFile(filePath))) missingFileWorkIds.add(workId);
    })
  );

  const itemsByWorkId = new Map();
  for (const row of pageRows) {
    const workId = Number(row.id);
    const sourceCorpus = {
      id: Number(row.corpus_id),
      name: String(row.corpus_name || '').trim() || `Corpus ${row.corpus_id}`,
      owner_username: String(row.owner_username || '').trim(),
    };

    if (!itemsByWorkId.has(workId)) {
      itemsByWorkId.set(
        workId,
        mapWorkRowToBrowserItem(row, {
          source_corpora: [sourceCorpus],
          source_corpus_ids: [sourceCorpus.id],
          source_corpora_count: 1,
          provisional: importedWorkIdSet.size === 0,
        })
      );
      continue;
    }

    const existing = itemsByWorkId.get(workId);
    if (!existing.source_corpus_ids.includes(sourceCorpus.id)) {
      existing.source_corpora = [...existing.source_corpora, sourceCorpus];
      existing.source_corpus_ids = [...existing.source_corpus_ids, sourceCorpus.id];
      existing.source_corpora_count = existing.source_corpora.length;
    }
  }

  const items = [...itemsByWorkId.values()].map((item) => ({
    ...item,
    file_missing: missingFileWorkIds.has(Number(item.work_id ?? item.id)),
  }));
  return {
    items,
    totalCount: pendingFiles.size,
    missingFileCount: missingFileWorkIds.size,
    pendingCountByCorpus,
    downloadedCountByCorpus,
  };
}

// Upstream file presence for the Kantropos browse (D5): stat(...).isFile(); a
// directory or any error counts as missing. Probes of one stored path share a single
// in-flight stat, at most maxInFlight stats run at once across all requests,
// and results are cached for ttlMs, at most maxEntries of them (oldest
// inserted evicted first). A file that appears or disappears shows up to ttlMs
// late.
const UPSTREAM_PROBE_DEFAULTS = { ttlMs: 60_000, maxEntries: 100_000, maxInFlight: 16, now: () => Date.now() };

function newUpstreamProbeState(options) {
  return { ...options, cache: new Map(), inFlight: new Map(), active: 0, waiting: [] };
}

let upstreamProbe = newUpstreamProbeState(UPSTREAM_PROBE_DEFAULTS);

// Test hook: replaces the bounds and clock and resets every probe state.
// Returns read-only views of the new state.
export function configureUpstreamFileProbe(options = {}) {
  const state = newUpstreamProbeState({ ...UPSTREAM_PROBE_DEFAULTS, ...options });
  upstreamProbe = state;
  return { cacheSize: () => state.cache.size, outstanding: () => state.active };
}

// fs.promises.stat under the global cap shared by every Kantropos browse stat
// (PDF probes, target directory, metadata.bib); null on any error. A freed
// slot passes straight to the next waiter, so a newcomer cannot slip in
// between and exceed the cap.
async function boundedStat(filePath) {
  const state = upstreamProbe;
  if (state.active < state.maxInFlight) state.active += 1;
  else await new Promise((resolve) => state.waiting.push(resolve));
  try {
    return await fs.promises.stat(filePath);
  } catch {
    return null;
  } finally {
    const next = state.waiting.shift();
    if (next) next();
    else state.active -= 1;
  }
}

export function probeUpstreamFile(filePath) {
  // Keyed and stat'ed by the stored (trimmed) path as is: no normalization, so
  // presence is decided exactly as a direct stat of that path decides it.
  const key = String(filePath || '').trim();
  if (!key) return Promise.resolve(false);
  const state = upstreamProbe;
  const hit = state.cache.get(key);
  if (hit) {
    if (state.now() - hit.at < state.ttlMs) return Promise.resolve(hit.present);
    state.cache.delete(key);
  }
  const pending = state.inFlight.get(key);
  if (pending) return pending;
  const probe = boundedStat(key).then((stats) => {
    const present = stats?.isFile() === true;
    state.inFlight.delete(key);
    state.cache.set(key, { present, at: state.now() });
    while (state.cache.size > state.maxEntries) state.cache.delete(state.cache.keys().next().value);
    return present;
  });
  state.inFlight.set(key, probe);
  return probe;
}

async function buildKantroposBrowsePayload(db, targetId, options = {}) {
  const target = getKantroposTargetById(targetId);
  if (!target) return null;

  const currentLimit = Math.max(1, Math.min(500, coerceInt(options.currentLimit, 120) || 120));
  const pendingLimit = Math.max(1, Math.min(500, coerceInt(options.pendingLimit, 120) || 120));

  // Every DB read of the payload but the graph edges, in one read transaction
  // before the first await: an assignment change while the probes run cannot
  // make the top-level corpora and target.assigned_corpora disagree.
  const snapshot = db.transaction(() => {
    const importedWorkIdSet = listImportedKantroposWorkIdSet(db, target);
    return {
      assignedCorpora: listAssignedCorporaForKantroposTarget(db, targetId),
      currentItemsCount: listImportedKantroposWorkItemCount(db, target),
      importedWorkIdSet,
      currentItems: listImportedKantroposWorkItems(db, target, currentLimit),
      pendingRead: readPendingKantroposWorkRows(db, targetId, importedWorkIdSet, pendingLimit),
      assignmentsByTarget: readKantroposAssignmentsByTarget(db),
    };
  })();
  const { assignedCorpora, currentItemsCount, importedWorkIdSet, currentItems, assignmentsByTarget } = snapshot;
  // Stats and counts only this target's metadata.bib, alongside the PDF probes.
  const [pending, overviews] = await Promise.all([
    probePendingKantroposWorkItems(snapshot.pendingRead, importedWorkIdSet),
    listKantroposCorporaOverview(db, { targetId, assignmentsByTarget }),
  ]);
  const pendingMissingFileCount = pending.missingFileCount;
  // "N pending" promises what will actually reach the RAG, so it excludes works
  // whose PDF is gone; those are reported separately (spec line 24).
  const pendingItemsCount = pending.totalCount - pendingMissingFileCount;
  const pendingItems = pending.items;

  const assignedById = new Map(
    assignedCorpora.map((corpus) => [
      Number(corpus.id),
      {
        ...corpus,
        downloaded_count: pending.downloadedCountByCorpus.get(Number(corpus.id)) || 0,
        pending_count: pending.pendingCountByCorpus.get(Number(corpus.id)) || 0,
      },
    ])
  );

  const overview = overviews.find((entry) => String(entry.id) === String(targetId)) || null;

  return {
    source: 'api',
    target: overview || target,
    summary: {
      current_items_count: currentItemsCount,
      pending_items_count: pendingItemsCount,
      pending_skipped_missing_file: pendingMissingFileCount,
      assigned_corpora_count: assignedCorpora.length,
      metadata_bib_modified_at: overview?.metadata_bib_modified_at || '',
      metadata_bib_exists: Boolean(overview?.metadata_bib_exists),
      metadata_bib_path: overview?.metadata_bib_path || '',
      metadata_entry_count: overview?.metadata_entry_count ?? null,
      has_imported_current: currentItemsCount > 0,
      pending_is_provisional: currentItemsCount === 0,
      current_items_loaded: currentItems.length,
      // Same semantics as pending_items_count: file-missing rows are excluded,
      // otherwise the UI can read "Loaded 120 of 100".
      pending_items_loaded: pendingItems.filter((item) => !item?.file_missing).length,
      current_items_has_more: currentItems.length < currentItemsCount,
      // Paging compares against the full list, which still includes the
      // file-missing rows; pendingItemsCount deliberately excludes them.
      pending_items_has_more: pendingItems.length < pending.totalCount,
    },
    assigned_corpora: [...assignedById.values()],
    current_items: currentItems,
    pending_items: pendingItems,
    graph: buildKantroposGraphPayload(db, currentItems, pendingItems),
  };
}

function getCorpusKantroposAssignment(db, corpusId) {
  if (!Number.isFinite(Number(corpusId)) || Number(corpusId) <= 0) return null;
  const row = db
    .prepare(
      `SELECT a.corpus_id, a.target_id, a.target_name, a.target_path, a.updated_at, u.username AS updated_by_username
       FROM corpus_kantropos_assignments a
       LEFT JOIN users u ON u.id = a.updated_by_user_id
       WHERE a.corpus_id = ?`
    )
    .get(Number(corpusId));
  if (!row) return null;
  const target = getKantroposTargetById(row.target_id);
  return {
    corpus_id: Number(row.corpus_id),
    target_id: row.target_id,
    target_name: row.target_name,
    target_path: row.target_path,
    updated_at: row.updated_at || '',
    updated_by_username: row.updated_by_username || '',
    is_known_target: Boolean(target),
  };
}

export function getUserById(db, userId) {
  return cachedStatement(db, 'SELECT id, username, email, account_status, last_corpus_id FROM users WHERE id = ?')
    .get(userId);
}

function canonicalEmail(value) {
  const email = String(value || '').trim().toLowerCase();
  return email || null;
}

function generateOpaqueToken() {
  return crypto.randomBytes(32).toString('hex');
}

function hashOpaqueToken(token) {
  return crypto.createHash('sha256').update(String(token || '')).digest('hex');
}

function timestampPlusHours(hours) {
  return new Date(Date.now() + Math.max(0, Number(hours) || 0) * 60 * 60 * 1000)
    .toISOString()
    .replace('T', ' ')
    .replace(/\.\d{3}Z$/, '');
}

function isNonDeliverableRecipient(to) {
  const recipients = Array.isArray(to) ? to : [to];
  return recipients.every((recipient) => {
    const email = canonicalEmail(recipient);
    if (!email) return true;
    const domain = email.split('@')[1] || '';
    return (
      domain === 'example.com' ||
      domain.endsWith('.example') ||
      domain.endsWith('.invalid') ||
      domain.endsWith('.test') ||
      domain === 'localhost'
    );
  });
}

function initSmtpTransport() {
  if (smtpTransport) return smtpTransport;
  const host = process.env.RAG_FEEDER_SMTP_HOST || process.env.SMTP_HOST;
  if (!host) {
    smtpTransport = {
      async sendMail(options) {
        const firstLink = String(options.html || '').match(/href="([^"]+)"/)?.[1] || 'N/A';
        console.log('[mail] Console delivery');
        console.log('  To:', options.to);
        console.log('  Subject:', options.subject);
        console.log('  Link:', firstLink);
        return { messageId: `console-${Date.now()}` };
      },
    };
    return smtpTransport;
  }

  const port = Number(process.env.RAG_FEEDER_SMTP_PORT || process.env.SMTP_PORT || 587);
  const secure = String(process.env.RAG_FEEDER_SMTP_SECURE || process.env.SMTP_SECURE || 'false') === 'true';
  const user = process.env.RAG_FEEDER_SMTP_USER || process.env.SMTP_USER || '';
  const pass = process.env.RAG_FEEDER_SMTP_PASS || process.env.SMTP_PASS || '';
  const ignoreTLS = String(process.env.RAG_FEEDER_SMTP_IGNORE_TLS || process.env.SMTP_IGNORE_TLS || 'false') === 'true';
  const rejectUnauthorized = String(process.env.RAG_FEEDER_SMTP_TLS_REJECT_UNAUTHORIZED || process.env.SMTP_TLS_REJECT_UNAUTHORIZED || 'true') !== 'false';
  const transportOptions = {
    host,
    port,
    secure,
    tls: { rejectUnauthorized },
  };
  if (ignoreTLS) {
    transportOptions.ignoreTLS = true;
  }
  if (user || pass) {
    transportOptions.auth = { user, pass };
  }
  smtpTransport = nodemailer.createTransport(transportOptions);
  return smtpTransport;
}

// `mailTransport` (createApp's option) replaces SMTP when given; tests use it
// to read the mails the routes actually send.
async function sendTransactionalMail({ to, subject, html, text }, mailTransport = null) {
  if (isNonDeliverableRecipient(to)) {
    return (mailTransport || initSmtpTransport()).sendMail({ to, subject, html, text, from: SMTP_FROM });
  }
  const transport = mailTransport || initSmtpTransport();
  return transport.sendMail({
    from: `"Korpus Builder" <${SMTP_FROM}>`,
    to,
    subject,
    html,
    text,
  });
}

function issueAuthToken(user, authConfig = resolveAuthConfig()) {
  return jwt.sign({ sub: user.id, username: user.username }, authConfig.jwtSecret, {
    expiresIn: '7d',
  });
}

function authUserPayload(user, lastCorpusId = null, authConfig = resolveAuthConfig()) {
  return {
    id: user.id,
    username: user.username,
    email: user.email || null,
    account_status: user.account_status || 'active',
    last_corpus_id: lastCorpusId,
    is_admin: isAdminUser(user, authConfig),
  };
}

export function isAdminUser(user, authConfig = resolveAuthConfig()) {
  return String(user?.username || '') === authConfig.adminUsername;
}

function requireAuth(db, authConfig = resolveAuthConfig()) {
  return (req, res, next) => {
    if (isStubMode()) {
      req.user = { id: 0, username: 'stub', last_corpus_id: null };
      req.corpusId = null;
      return next();
    }
    const header = req.headers.authorization || '';
    const token = header.startsWith('Bearer ') ? header.slice(7) : null;
    if (!token) {
      return res.status(401).json({ error: 'Missing Authorization header' });
    }
    try {
      const payload = jwt.verify(token, authConfig.jwtSecret);
      const user = getUserById(db, payload.sub);
      if (!user) {
        return res.status(401).json({ error: 'Unknown user' });
      }
      req.corpusId = ensureLastCorpus(db, user, authConfig);
      req.corpusRole = req.corpusId ? resolveCorpusRole(db, user, req.corpusId, authConfig) : null;
      req.user = { ...user, last_corpus_id: req.corpusId };
      return next();
    } catch (error) {
      return res.status(401).json({ error: 'Invalid token' });
    }
  };
}

// Every place a stored file path may live, most likely first. Builds the
// list only; it probes nothing.
function downloadedFilePathCandidates(storedPath, context = {}) {
  const rawPath = String(storedPath || '').trim();
  if (!rawPath) return [];

  const candidates = [];
  const addCandidate = (candidate) => {
    const normalized = path.resolve(candidate);
    if (!candidates.includes(normalized)) candidates.push(normalized);
  };
  if (path.isAbsolute(rawPath)) {
    addCandidate(rawPath);
    const containerPrefix = `${path.sep}usr${path.sep}src${path.sep}app${path.sep}`;
    if (rawPath.startsWith(containerPrefix)) {
      addCandidate(path.resolve(REPO_ROOT, rawPath.slice(containerPrefix.length)));
    }
  } else {
    const libraryPath = path.resolve(PDF_LIBRARY_DIR, rawPath);
    const libraryRoot = path.resolve(PDF_LIBRARY_DIR);
    if (libraryPath === libraryRoot || libraryPath.startsWith(`${libraryRoot}${path.sep}`)) {
      addCandidate(libraryPath);
    }
    addCandidate(rawPath);
  }

  const originKey = String(context?.originKey || context?.origin_key || '').trim();
  if (originKey && path.basename(originKey) === 'metadata.bib') {
    const originDir = path.dirname(originKey);
    const relativeRaw = rawPath.replace(/^[/\\]+/, '');
    const baseName = path.basename(rawPath);
    if (relativeRaw) addCandidate(path.join(originDir, relativeRaw));
    if (baseName && baseName !== relativeRaw) addCandidate(path.join(originDir, baseName));
  }

  return candidates;
}

// The first existing candidate, else the first candidate (callers report it
// as missing), else null.
function resolveDownloadedFilePath(storedPath, context = {}) {
  const candidates = downloadedFilePathCandidates(storedPath, context);
  return candidates.find((candidate) => fs.existsSync(candidate)) || candidates[0] || null;
}

// The first existing candidate or null; each path is probed once.
export function findDownloadedFilePath(storedPath, context = {}) {
  return downloadedFilePathCandidates(storedPath, context).find((candidate) => fs.existsSync(candidate)) || null;
}

function normalizeIngestSourceMetadata(value) {
  if (!value || typeof value !== 'object') return null;
  const out = {};
  if (typeof value.title === 'string' && value.title.trim()) out.title = value.title.trim();
  if (Array.isArray(value.authors)) {
    const authors = value.authors
      .map((item) => String(item || '').trim())
      .filter(Boolean);
    if (authors.length > 0) out.authors = authors;
  }
  if (typeof value.year === 'number' && Number.isFinite(value.year)) {
    out.year = Math.trunc(value.year);
  } else if (typeof value.year === 'string' && value.year.trim()) {
    out.year = value.year.trim();
  }
  if (typeof value.doi === 'string' && value.doi.trim()) out.doi = value.doi.trim();
  if (typeof value.source === 'string' && value.source.trim()) out.source = value.source.trim();
  if (typeof value.publisher === 'string' && value.publisher.trim()) out.publisher = value.publisher.trim();
  return Object.keys(out).length > 0 ? out : null;
}

function upsertIngestSourceMetadata(db, { corpusId, ingestSource, sourcePdf, sourceMetadata }) {
  if (!ingestSource || !sourceMetadata) return false;
  const corpusKey = Number.isFinite(Number(corpusId)) ? Number(corpusId) : 0;
  let yearInt = null;
  if (Number.isInteger(sourceMetadata.year)) {
    yearInt = sourceMetadata.year;
  } else if (typeof sourceMetadata.year === 'string' && /^\d+$/.test(sourceMetadata.year.trim())) {
    yearInt = Number(sourceMetadata.year.trim());
  }
  const authorsJson = Array.isArray(sourceMetadata.authors)
    ? JSON.stringify(sourceMetadata.authors)
    : null;

  db.prepare(
    `INSERT INTO ingest_source_metadata
      (corpus_id, ingest_source, source_pdf, title, authors, year, doi, source, publisher)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(corpus_id, ingest_source)
     DO UPDATE SET
       source_pdf = excluded.source_pdf,
       title = COALESCE(excluded.title, ingest_source_metadata.title),
       authors = COALESCE(excluded.authors, ingest_source_metadata.authors),
       year = COALESCE(excluded.year, ingest_source_metadata.year),
       doi = COALESCE(excluded.doi, ingest_source_metadata.doi),
       source = COALESCE(excluded.source, ingest_source_metadata.source),
       publisher = COALESCE(excluded.publisher, ingest_source_metadata.publisher),
       updated_at = CURRENT_TIMESTAMP`
  ).run(
    corpusKey,
    String(ingestSource),
    sourcePdf || null,
    sourceMetadata.title || null,
    authorsJson,
    yearInt,
    sourceMetadata.doi || null,
    sourceMetadata.source || null,
    sourceMetadata.publisher || null
  );
  return true;
}

function coercePositiveInt(value, fallback, minValue = 1) {
  const normalized = coerceInt(value, fallback);
  if (!Number.isFinite(normalized)) {
    return fallback;
  }
  return normalized >= minValue ? normalized : minValue;
}

// The seven expansion fields the keyword search and the uploaded-docs paths
// share; `defaults` is the path's RECURSION_DEFAULTS entry. relatedDepth sets
// both directions unless a direction names its own depth.
function buildExpansion(body, defaults) {
  const explicitDepth = coerceInt(body?.relatedDepth, null);
  return {
    relatedDepthDownstream: coercePositiveInt(
      coerceInt(body?.relatedDepthDownstream, explicitDepth ?? null),
      defaults.relatedDepthDownstream,
      0
    ),
    relatedDepthUpstream: coercePositiveInt(
      coerceInt(body?.relatedDepthUpstream, explicitDepth ?? null),
      defaults.relatedDepthUpstream,
      0
    ),
    maxRelated: coercePositiveInt(body?.maxRelated, defaults.maxRelated, 1),
    relatedSort: coerceRelatedSort(body?.relatedSort),
    promotionMode: coercePromotionMode(body?.promotionMode),
    includeDownstream: body?.includeDownstream === undefined
      ? defaults.includeDownstream
      : Boolean(body.includeDownstream),
    includeUpstream: body?.includeUpstream === undefined
      ? defaults.includeUpstream
      : Boolean(body.includeUpstream),
  };
}

function applyKeywordSearchExpansionArgs(args, expansion) {
  if (expansion.includeDownstream || expansion.includeUpstream) {
    args.push('--related-depth-downstream', String(expansion.relatedDepthDownstream));
    if (!expansion.includeDownstream) {
      args.push('--no-include-downstream');
    }
    if (expansion.includeUpstream) {
      args.push('--include-upstream');
      args.push('--related-depth-upstream', String(expansion.relatedDepthUpstream));
    }
  } else {
    args.push('--related-depth', String(0));
    args.push('--no-include-downstream');
  }
  args.push('--max-related', String(expansion.maxRelated));
  // Rank-then-cap: decides WHICH related works survive the cap (spec 12).
  if (expansion.relatedSort) args.push('--related-sort', String(expansion.relatedSort));
}

// BE-59: the last error handler. Without it an error no route catches
// (multer, the body parser, an async throw) reaches Express's default
// handler, which answers HTML with the stack outside NODE_ENV=production.
// A file route may have set its own headers before failing (send's 416 after
// Content-Type: application/pdf, a snapshot's Content-Encoding: gzip); the
// JSON answer drops them and keeps only a 416's Content-Range. A 4xx echoes
// its message only when exposed and not a filesystem error (send turns an
// ENOENT between its stat and open into an exposed 404 naming the absolute
// path); otherwise it answers the status text. Every 4xx is logged without
// its message, body or query; a 5xx goes through the one 500 rule.
const FINAL_ERROR_ENTITY_HEADERS = ['Content-Type', 'Content-Disposition', 'Content-Encoding', 'Content-Length', 'ETag', 'Last-Modified'];
const clientErrorStatus = (error) => [error?.status, error?.statusCode]
  .find((value) => Number.isInteger(value) && value >= 400 && value <= 499);
const isFilesystemError = (error) => Boolean(
  error?.syscall || error?.path || (typeof error?.code === 'string' && error.code.startsWith('E'))
);
// The URL's query is left out too: download tickets travel in it.
const clientErrorLogFields = (error) => ({
  name: error?.name, type: error?.type, code: error?.code, syscall: error?.syscall,
});
export function createFinalErrorHandler({ sendServerError }) {
  return (error, req, res, next) => {
    if (res.headersSent) return next(error);
    for (const header of FINAL_ERROR_ENTITY_HEADERS) res.removeHeader(header);
    const status = clientErrorStatus(error);
    if (status !== undefined) {
      // Only these fields: a body-parser error carries the raw body (a login's
      // password) in `body` and, on Node 20+, a quote of it in `message`.
      console.warn(`[express] ${req.method} ${req.path} ${status}:`, clientErrorLogFields(error));
      const echo = error.expose && error.message && !isFilesystemError(error);
      return res.status(status).json({ error: echo ? error.message : (http.STATUS_CODES[status] || 'Bad request') });
    }
    return sendServerError(req, res, `express ${req.method} ${req.path}`, error, 'Internal server error');
  };
}

// keyword_search.py and seed_expand.py report an expansion that OpenAlex quota
// stopped early as `quota_exhausted: true` plus `message` in their JSON (the
// results fetched before the stop are kept). Logs it and returns the message,
// or null when the run was not stopped.
export function openAlexQuotaStop(route, payload) {
  if (!payload?.quota_exhausted) return null;
  const message = String(payload.message || 'OpenAlex quota exhausted; expansion stopped early.');
  console.warn(`[${route}] ${message}`);
  return message;
}

// Shared by /api/keyword-search and /api/keyword-search/preview: validates
// the request body and builds the keyword_search.py argv. `error` is set
// (and `args` unusable) when a required filter is missing.
export function keywordSearchErrorResponse(error) {
  const rawMessage = String(error?.message || 'Keyword search failed');
  const rateLimit = openAlexRateLimitText(rawMessage);
  if (rateLimit) return { status: 429, message: rateLimit };
  const queryMatch = rawMessage.match(/(?:QuerySyntaxError|ValueError):\s*([^\n]+)/);
  if (queryMatch) return { status: 400, message: queryMatch[1].trim() };
  return { status: 500, message: rawMessage };
}

const TOPIC_ID_RE = /^T\d+$/;
const MAX_TOPICS_PER_SEARCH = 50; // OpenAlex caps an OR filter at 50 values

// Topics arrive from the UI as [{ id, label }] (or bare ids / OpenAlex URLs).
// Reduce them to validated bare ids plus one label per id, in order, deduped.
export function parseTopicSelection(raw) {
  const ids = [];
  const labels = [];
  if (!Array.isArray(raw)) return { ids, labels };
  for (const entry of raw) {
    const idValue = typeof entry === 'string' ? entry : entry?.id;
    if (typeof idValue !== 'string') continue;
    const id = idValue.trim().replace(/\/+$/, '').split('/').pop().toUpperCase();
    if (!TOPIC_ID_RE.test(id) || ids.includes(id)) continue;
    const label = typeof entry === 'object' && entry !== null && typeof entry.label === 'string' && entry.label.trim()
      ? entry.label.trim().slice(0, 200)
      : id;
    ids.push(id);
    labels.push(label);
    if (ids.length >= MAX_TOPICS_PER_SEARCH) break;
  }
  return { ids, labels };
}

// Shape of the OpenAlex /autocomplete/topics payload the UI needs.
export function normalizeTopicSuggestions(payload) {
  const out = [];
  for (const item of Array.isArray(payload?.results) ? payload.results : []) {
    const id = String(item?.id || '').split('/').pop().toUpperCase();
    if (!TOPIC_ID_RE.test(id)) continue;
    out.push({
      id,
      label: String(item?.display_name || id),
      hint: typeof item?.hint === 'string' ? item.hint : '',
      works_count: Number.isFinite(Number(item?.works_count)) ? Number(item.works_count) : null,
    });
  }
  return out;
}

// Mirrors search_credits_per_page in dl_lit: text search 10 credits a page,
// pure filter listing 1 (measured against the live API, 2026-09-07).
function searchCreditsPerPage(query) {
  return String(query || '').trim() ? 10 : 1;
}

export function buildKeywordSearchArgs(req) {
  const query = req.body?.query?.trim();
  const seedJson = req.body?.seedJson;
  const author = req.body?.author?.trim() || '';
  const yearFrom = coerceInt(req.body?.yearFrom, null);
  const yearTo = coerceInt(req.body?.yearTo, null);
  const topics = parseTopicSelection(req.body?.topics);
  if (!query && !seedJson && !author && !yearFrom && !yearTo && topics.ids.length === 0) {
    return { error: 'query, seedJson, topics, author, or year filter is required' };
  }

  const field = req.body?.field || 'default';
  // 0 = uncapped; the user opts into a cap via maxResults
  const maxResults = Math.max(0, Math.trunc(coerceInt(req.body?.maxResults, 0) ?? 0));
  const sort = typeof req.body?.sort === 'string' ? req.body.sort.trim() : '';
  if (sort && !KEYWORD_SEARCH_SORTS.has(sort)) {
    return { error: `Unknown sort option: ${sort}` };
  }
  const mailto = req.body?.mailto || '';
  const enqueue = Boolean(req.body?.enqueue);
  const dbPath = DB_PATH;

  const args = ['--db-path', dbPath, '--max-results', String(maxResults), '--field', String(field)];
  if (sort) args.push('--sort', sort);
  const expansion = buildExpansion(req.body, RECURSION_DEFAULTS.keyword);

  if (seedJson) {
    const seedPayload = typeof seedJson === 'string' ? seedJson : JSON.stringify(seedJson);
    args.push('--seed-json', seedPayload);
  } else {
    args.push('--query', query || '');
  }
  if (author) args.push('--author', author);
  if (topics.ids.length > 0) {
    args.push('--topics', topics.ids.join(','));
    args.push('--topic-labels', JSON.stringify(topics.labels));
  }
  if (yearFrom) args.push('--year-from', String(yearFrom));
  if (yearTo) args.push('--year-to', String(yearTo));
  if (mailto) args.push('--mailto', String(mailto));
  if (enqueue) args.push('--enqueue');
  applyKeywordSearchExpansionArgs(args, expansion);

  return { args };
}

function buildUploadedDocsExpansion(body = {}) {
  return {
    relatedDepth: coercePositiveInt(coerceInt(body?.relatedDepth, null), RECURSION_DEFAULTS.uploadedDocs.relatedDepth, 0),
    ...buildExpansion(body, RECURSION_DEFAULTS.uploadedDocs),
  };
}

// Each setting maps 1:1 onto the environment variable the Python scripts
// already read, so this is a UI over the existing env plumbing rather than a
// new configuration mechanism. `secret: true` values are never returned to the
// client — the API reports only whether they are set.
let appSettingsDb = null;

const APP_SETTING_DEFS = [
  { key: 'openalex_api_key', env: 'OPENALEX_API_KEY', secret: true },
  { key: 'openalex_rps', env: 'RAG_FEEDER_OPENALEX_RPS', secret: false },
  { key: 'search_warn_threshold', env: 'RAG_FEEDER_SEARCH_WARN_THRESHOLD', secret: false },
  { key: 'llm_provider', env: 'RAG_FEEDER_LLM_PROVIDER', secret: false },
  { key: 'openai_base_url', env: 'RAG_FEEDER_OPENAI_BASE_URL', secret: false },
  { key: 'openai_api_key', env: 'OPENAI_API_KEY', secret: true },
  { key: 'gemini_api_key', env: 'GEMINI_API_KEY', secret: true },
  { key: 'extract_model', env: 'RAG_FEEDER_API_EXTRACT_MODEL', secret: false },
  { key: 'openai_model', env: 'RAG_FEEDER_OPENAI_MODEL', secret: false },
  { key: 'gemini_model', env: 'RAG_FEEDER_GEMINI_MODEL', secret: false },
  { key: 'inline_cheap_model', env: 'RAG_FEEDER_API_INLINE_CHEAP_MODEL', secret: false },
  { key: 'inline_model', env: 'RAG_FEEDER_API_INLINE_MODEL', secret: false },
];

const APP_SETTING_BY_KEY = new Map(APP_SETTING_DEFS.map((def) => [def.key, def]));

function readAppSettings(db) {
  if (!tableExists(db, 'app_settings')) return {};
  const rows = db.prepare('SELECT key, value FROM app_settings').all();
  const out = {};
  for (const row of rows) {
    const value = String(row.value ?? '').trim();
    if (value) out[String(row.key)] = value;
  }
  return out;
}

function appSettingsEnv() {
  if (!appSettingsDb) return {};
  let stored = {};
  try {
    stored = readAppSettings(appSettingsDb);
  } catch {
    return {};
  }
  const env = {};
  for (const def of APP_SETTING_DEFS) {
    const value = stored[def.key];
    if (value) env[def.env] = value;
  }
  return env;
}

// The inline-extraction models of /api/extract-bibliography: the Admin setting,
// else the env, else the default. `cheap` runs the first inline retry after a
// zero-yield page run; `pro` is the last resort and the get_bib_pages fallback.
export function extractionInlineModels(settingsEnv = appSettingsEnv(), env = process.env) {
  const pick = (name, fallback) => settingsEnv?.[name] || env?.[name] || fallback;
  return {
    cheap: pick('RAG_FEEDER_API_INLINE_CHEAP_MODEL', 'gemini-3-flash-preview'),
    pro: pick('RAG_FEEDER_API_INLINE_MODEL', 'gemini-3.1-pro-preview'),
  };
}

// Every Python child is spawned through this runner, so all of them get the
// same PYTHONPATH and the Admin-tab settings (see pythonProcess.js).
const pythonRunner = createPythonRunner({
  pythonExec: PYTHON_EXEC,
  dlLitProjectDir: DL_LIT_PROJECT_DIR,
  repoRoot: REPO_ROOT,
  dbPath: DB_PATH,
  appSettingsEnv,
});
const { pythonEnv, spawnPython, runPythonJson, parseJsonFromOutput } = pythonRunner;

function coerceInt(value, fallback = null) {
  if (value === undefined || value === null || value === '') {
    return fallback;
  }
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

// Shared query-string parsing for the seed-candidates route, extracted so it
// can be unit-tested directly (the route itself needs a real corpus/auth
// fixture DB to drive end-to-end). Clamps limit to 1..2000 and offset to >=0
// — note Math.trunc happens before clamping, and a bad/zero limit clamps to
// 1 rather than falling back to the 200 default (only a missing/empty value
// falls back, via coerceInt's own fallback param).
export function parseCandidatePaging(query = {}) {
  const limit = Math.max(1, Math.min(2000, Math.trunc(coerceInt(query?.limit, 200))));
  const offset = Math.max(0, Math.trunc(coerceInt(query?.offset, 0)));
  const sortKey = String(query?.sort || '').trim().toLowerCase();
  const sort = SEED_CANDIDATE_SORT_KEYS.has(sortKey) ? sortKey : '';
  const dir = String(query?.dir || '').trim().toLowerCase() === 'desc' ? 'desc' : 'asc';
  return { limit, offset, sort, dir };
}

function coerceBoolEnv(value, fallback) {
  if (value === undefined || value === null || value === '') {
    return fallback;
  }
  const normalized = String(value).trim().toLowerCase();
  if (['1', 'true', 'yes', 'on'].includes(normalized)) {
    return true;
  }
  if (['0', 'false', 'no', 'off'].includes(normalized)) {
    return false;
  }
  return fallback;
}

// Must match RELATED_SORT_OPTIONS in backend/scripts/keyword_search.py.
const RELATED_SORT_VALUES = new Set(['most_cited', 'newest']);
const RELATED_SORT_DEFAULT = 'most_cited';

function coerceRelatedSort(value) {
  const raw = String(value || '').trim().toLowerCase();
  return RELATED_SORT_VALUES.has(raw) ? raw : RELATED_SORT_DEFAULT;
}

// Promotion modes (spec lines 10 & 11). 'new_seed' promotes only the selected
// items and lands the expansion as fresh seeds in section 2 for review;
// 'download_all' is the historical behaviour that pulls the expansion straight
// into the corpus pipeline.
const PROMOTION_MODE_VALUES = new Set(['new_seed', 'download_all']);
const PROMOTION_MODE_DEFAULT = 'new_seed';

function coercePromotionMode(value) {
  const raw = String(value || '').trim().toLowerCase();
  return PROMOTION_MODE_VALUES.has(raw) ? raw : PROMOTION_MODE_DEFAULT;
}

const RECURSION_DEFAULTS = {
  keyword: {
    relatedDepthDownstream: Math.max(0, coerceInt(process.env.RAG_FEEDER_RELATED_DEPTH, 0) || 0),
    relatedDepthUpstream: Math.max(0, coerceInt(process.env.RAG_FEEDER_RELATED_DEPTH_UPSTREAM, 0) || 0),
    maxRelated: Math.max(1, coerceInt(process.env.RAG_FEEDER_MAX_RELATED, 30) || 30),
    relatedSort: RELATED_SORT_DEFAULT,
    promotionMode: PROMOTION_MODE_DEFAULT,
    includeDownstream: coerceBoolEnv(process.env.RAG_FEEDER_INCLUDE_DOWNSTREAM, false),
    includeUpstream: coerceBoolEnv(process.env.RAG_FEEDER_INCLUDE_UPSTREAM, false),
  },
  uploadedDocs: {
    relatedDepth: Math.max(0, coerceInt(process.env.RAG_FEEDER_RELATED_DEPTH, 0) || 0),
    relatedDepthDownstream: Math.max(0, coerceInt(process.env.RAG_FEEDER_RELATED_DEPTH, 0) || 0),
    relatedDepthUpstream: Math.max(0, coerceInt(process.env.RAG_FEEDER_RELATED_DEPTH_UPSTREAM, 0) || 0),
    maxRelated: Math.max(1, coerceInt(process.env.RAG_FEEDER_MAX_RELATED, 30) || 30),
    relatedSort: RELATED_SORT_DEFAULT,
    promotionMode: PROMOTION_MODE_DEFAULT,
    includeDownstream: coerceBoolEnv(process.env.RAG_FEEDER_INCLUDE_DOWNSTREAM, false),
    includeUpstream: coerceBoolEnv(process.env.RAG_FEEDER_INCLUDE_UPSTREAM, false),
  },
};

function getLogSettings() {
  const logDir = process.env.RAG_FEEDER_LOG_DIR || path.join(REPO_ROOT, 'logs');
  const maxFiles = Math.max(0, coerceInt(process.env.RAG_FEEDER_LOG_MAX_FILES, 5) || 5);
  return {
    logDir,
    maxFiles,
    appLogFile: path.join(logDir, 'backend-app.log'),
    // The escaped-format generation (D11); the old file is admin-only history.
    pipelineLogFile: path.join(logDir, 'backend-pipeline-v2.log'),
    legacyPipelineLogFile: path.join(logDir, 'backend-pipeline.log'),
  };
}

// D11: a corpus tag is trusted only in the fixed position the extraction
// route writes it, right after the timestamp and one of these fixed labels
// (each also with the ` ERROR` suffix). Anything else -- `corpus=` in message
// text, a [DAEMON] line, a line without the timestamp, a tag after another
// group -- is unclassified and admin-only, in the tail and on the live socket.
const SCOPED_LOG_LABEL_BASES = [
  'extract-status',
  '/api/extract-bibliography',
  'get_bib_pages',
  'APIscraper',
  'APIscraper inline fallback',
  'APIscraper (reused pages)',
  'APIscraper (page mode)',
  'APIscraper inline',
];
export const SCOPED_LOG_LABELS = new Set(
  SCOPED_LOG_LABEL_BASES.flatMap((label) => [label, `${label} ERROR`])
);
const LOG_LINE_CORPUS_RE = /^\[[0-9T:.Z-]+\] \[([^\]]+)\] ?\[corpus=([0-9]+)\]/;

export function logLineCorpusId(line) {
  const match = LOG_LINE_CORPUS_RE.exec(String(line ?? ''));
  if (!match || !SCOPED_LOG_LABELS.has(match[1])) return null;
  return Number(match[2]);
}

// Both pipeline writers (logSocket.broadcast, the index.js fallback, the
// worker's log()) write one record per line: a continuation can never be
// classified apart from its header.
export function escapeLogLineBreaks(text) {
  return String(text ?? '').replace(/\r\n|\r|\n/g, '\\n');
}

const LOG_READ_CHUNK_BYTES = 64 * 1024;
const LOG_ROTATED = Symbol('log rotated');

function logWindowPaths(baseFilePath, { includeRotated, maxFiles }) {
  const paths = [baseFilePath];
  if (includeRotated) {
    for (let i = 1; i <= maxFiles; i += 1) paths.push(`${baseFilePath}.${i}`);
  }
  return paths;
}

// Reads one file backwards from its pinned size and hands each complete line,
// newest first, to `onLine`; `onLine` returns true to stop. Returns
// LOG_ROTATED when the file is not the one pinned (a rotation ran) or shrank
// before or under the read, true when `onLine` stopped the walk, false when the file was
// read to its start. Any other open or read error rejects: the request fails
// rather than answering a partial window.
async function readLogFileBackwards(filePath, pin, onLine) {
  let handle;
  try {
    handle = await fs.promises.open(filePath, 'r');
  } catch (error) {
    if (error?.code === 'ENOENT') return pin === null ? false : LOG_ROTATED;
    throw error;
  }
  try {
    const stat = await handle.stat();
    if (pin === null || stat.dev !== pin.dev || stat.ino !== pin.ino) return LOG_ROTATED;
    // Same inode but smaller than pinned: truncated under the read.
    if (stat.size < pin.size) return LOG_ROTATED;
    let position = pin.size;
    // The unfinished record's bytes, kept as separate copies in file order and
    // joined once when the record's start is found, so a long record is
    // copied O(record size) times, not once per chunk.
    let pending = [];
    const chunk = Buffer.alloc(LOG_READ_CHUNK_BYTES);
    const emit = (head) => {
      const parts = pending.length ? [head, ...pending] : null;
      pending = [];
      return onLine(parts ? Buffer.concat(parts).toString('utf8') : head.toString('utf8'));
    };
    while (position > 0) {
      const len = Math.min(LOG_READ_CHUNK_BYTES, position);
      position -= len;
      // A read may return fewer bytes than asked: keep reading until the chunk
      // is full. End of file before that means the file shrank under the read.
      let got = 0;
      while (got < len) {
        const { bytesRead } = await handle.read(chunk, got, len - got, position + got);
        if (bytesRead <= 0) return LOG_ROTATED;
        got += bytesRead;
      }
      let lineEnd = len;
      for (let i = len - 1; i >= 0; i -= 1) {
        if (chunk[i] !== 0x0a) continue;
        if (emit(chunk.subarray(i + 1, lineEnd))) return true;
        lineEnd = i;
      }
      if (lineEnd > 0) pending.unshift(Buffer.from(chunk.subarray(0, lineEnd)));
    }
    if (pending.length && emit(Buffer.alloc(0))) return true;
    return false;
  } finally {
    await handle.close().catch(() => {});
  }
}

async function readLogWindowAttempt(paths, { safeLimit, safeCursor, accept }) {
  const pins = await Promise.all(
    paths.map((p) =>
      fs.promises.stat(p).then(
        ({ dev, ino, size }) => ({ dev, ino, size }),
        // Only a missing file is an empty slot; any other stat error fails the read.
        (error) => {
          if (error?.code === 'ENOENT') return null;
          throw error;
        }
      )
    )
  );
  const collected = [];
  let seen = 0;
  let hasMore = false;
  const onLine = (raw) => {
    const line = raw.trimEnd();
    if (!line || !accept(line)) return false;
    if (seen === safeCursor + safeLimit) {
      hasMore = true;
      return true;
    }
    if (seen >= safeCursor) collected.push(line);
    seen += 1;
    return false;
  };
  for (let i = 0; i < paths.length; i += 1) {
    const result = await readLogFileBackwards(paths[i], pins[i], onLine);
    if (result === LOG_ROTATED) return LOG_ROTATED;
    if (result) break;
  }
  collected.reverse();
  return { entries: collected, hasMore, nextCursor: safeCursor + collected.length, cursor: safeCursor };
}

// D10: the newest files first (base, base.1 … base.<maxFiles>, then the same
// for `olderBase`), each read backwards in chunks, stopping once the window and
// one more accepted line are seen. The window is pinned against rotation; a
// rotation during the read restarts it once, a second one throws LOG_ROTATED.
export async function readLogWindow(
  baseFilePath,
  { limit = 200, cursor = 0, includeRotated = true, maxFiles = 5, accept = () => true, olderBase = null } = {}
) {
  const paths = logWindowPaths(baseFilePath, { includeRotated, maxFiles });
  if (olderBase) paths.push(...logWindowPaths(olderBase, { includeRotated, maxFiles }));
  const safeLimit = Math.max(1, Math.trunc(Number(limit)) || 200);
  const safeCursor = Math.max(0, Math.trunc(Number(cursor)) || 0);
  for (let attempt = 0; attempt < 2; attempt += 1) {
    const result = await readLogWindowAttempt(paths, { safeLimit, safeCursor, accept });
    if (result !== LOG_ROTATED) return result;
  }
  throw Object.assign(new Error('Log rotated during the read'), { code: 'LOG_ROTATED' });
}

async function getPdfPageCount(pdfPath) {
  if (!pdfPath || !fs.existsSync(pdfPath)) return null;
  try {
    const { stdout } = await spawnPython(PDF_PAGE_COUNT_SCRIPT, [pdfPath]).done;
    const parsed = Number.parseInt(String(stdout || '').trim(), 10);
    return Number.isFinite(parsed) && parsed > 0 ? parsed : null;
  } catch (error) {
    console.warn(`[/api/extract-bibliography] Could not read page count for ${pdfPath}: ${error?.message || error}`);
    return null;
  }
}

async function llmUploadPdf(pdfPath) {
  const { stdout } = await spawnPython(LLM_UPLOAD_PDF_SCRIPT, [pdfPath], { label: 'llm_upload_pdf' }).done;
  const parsed = parseJsonFromOutput(stdout || '');
  if (!parsed?.name) {
    throw new Error(`Gemini upload returned invalid payload: ${stdout}`);
  }
  return parsed.name;
}

async function llmDeleteUploaded(uploadedFileName) {
  if (!uploadedFileName) return;
  try {
    await spawnPython(LLM_DELETE_UPLOAD_SCRIPT, [uploadedFileName], { label: 'llm_delete_upload' }).done;
  } catch (error) {
    console.warn(
      `[/api/extract-bibliography] Failed to delete uploaded LLM file ${uploadedFileName}: ${error?.message || error}`
    );
  }
}

// The largest page GET /api/corpus serves; the frontend's largest request is
// CORPUS_POLL_PAGE_ROWS = 1000.
export const CORPUS_MAX_LIMIT = 1000;

const HASHER_BUSY_MESSAGE = 'The server is busy; try again in a moment.';

// Answers a full hashing queue with 503 + Retry-After; returns false for any
// other error so the caller can handle it.
function answerHasherBusy(res, error) {
  if (error?.code !== 'HASHER_BUSY') return false;
  res.set('Retry-After', '5');
  res.status(503).json({ error: HASHER_BUSY_MESSAGE });
  return true;
}

// Marks a one-time token that was already used (or expired) by the time its
// transaction ran, e.g. by a concurrent submission.
function spentTokenError() {
  const error = new Error('Token already used or expired');
  error.code = 'TOKEN_SPENT';
  return error;
}

// Extraction attempts (FE-73, spec D8): an opaque client id per Extract click.
const EXTRACTION_ATTEMPT_ID_RE = /^[A-Za-z0-9_-]{8,64}$/;

export function createApp({ broadcast, broadcastEvent, mailTransport, loginLimiter, extractionAttempts = {} } = {}) {
  const app = express();
  // One id per process: replies carry it, so a client can tell a restart
  // (which empties the attempt map and ends running extractions).
  const bootId = crypto.randomUUID();
  // userId:attemptId -> { corpusId, filename, state, at, endedAt }. A terminal
  // entry is kept for the replay window; only expired terminal entries are
  // evicted, and a map full of live ones answers 429 before enqueue.
  // `perUser` bounds one user's live entries (active or unexpired
  // terminal), so one user cannot fill the global cap for everyone.
  const {
    cap: attemptCap = 1000,
    perUser: attemptPerUser = 20,
    replayWindowMs: attemptReplayWindowMs = 3_600_000,
    now: attemptNow = Date.now,
  } = extractionAttempts;
  const attempts = new Map();
  const attemptUserPrefix = (user) => `${user?.id ?? ''}:`;
  const attemptKey = (user, attemptId) => `${attemptUserPrefix(user)}${attemptId}`;
  const userAttemptCount = (user) => {
    const prefix = attemptUserPrefix(user);
    let count = 0;
    for (const key of attempts.keys()) if (key.startsWith(prefix)) count += 1;
    return count;
  };
  const evictExpiredAttempts = () => {
    const now = attemptNow();
    for (const [key, entry] of attempts) {
      if (entry.endedAt !== null && now > entry.endedAt + attemptReplayWindowMs) attempts.delete(key);
    }
  };
  const signInLimiter = loginLimiter || createLoginLimiter();
  const send = typeof broadcast === 'function' ? broadcast : () => {};
  const sendEvent = typeof broadcastEvent === 'function' ? broadcastEvent : () => {};
  const corpusDownloadTickets = createTicketStore(); // { userId, corpusId, itemId }
  const upstreamDownloadTickets = createTicketStore(); // { userId, targetId, itemId }
  const authConfig = resolveAuthConfig();

  // Ensure temporary and output directories exist
  fs.mkdirSync(ARTIFACTS_DIR, { recursive: true });
  fs.mkdirSync(BIB_OUTPUT_DIR, { recursive: true });

  fs.mkdirSync(path.dirname(DB_PATH), { recursive: true });
  // 15 s: the first index build on a large works table takes seconds and may
  // coincide with a worker holding the write lock.
  const authDb = new Database(DB_PATH, { timeout: 15_000 });
  // pythonRunner is module-level but needs the settings table; hand it this
  // connection rather than reopening the DB on every spawn.
  appSettingsDb = authDb;
  // Test suites spin up multiple app instances in parallel; these settings
  // reduce transient SQLITE_BUSY / "database is locked" bootstrapping failures.
  try {
    authDb.pragma('journal_mode = WAL');
  } catch (error) {
    // keep default journal mode if WAL is unavailable
  }
  try {
    authDb.pragma('busy_timeout = 15000');
  } catch (error) {
    // timeout option already helps; pragma is best-effort
  }
  assertNoLegacyLibraryData(authDb);
  ensureAuthSchema(authDb);
  ensureSeedSchema(authDb);
  const defaultCorpusId = bootstrapDefaultCorpus(authDb, authConfig);
  migrateExistingToCorpus(authDb, defaultCorpusId);
  pruneStaleCorpusItems(authDb);
  const prunedOrphans = pruneOrphanedCorpusRows(authDb);
  if (Object.keys(prunedOrphans).length > 0) {
    console.log('[startup] Removed rows for deleted corpora:', prunedOrphans);
  }
  const orphanedRuns = markOrphanedSearchRuns(authDb, new Date().toISOString());
  if (orphanedRuns > 0) console.log(`[startup] Marked ${orphanedRuns} interrupted search run(s) as failed`);
  const requireAuthMiddleware = requireAuth(authDb, authConfig);
  // One 500 rule (D10): the admin reads the error's message, everyone else
  // the route's fallback; the server log always gets the whole error.
  const serverErrorText = (req, error, fallback) => (isAdminUser(req.user, authConfig) && error?.message) || fallback;
  const sendServerError = (req, res, route, error, fallback) => {
    console.error(`[${route}] Error:`, error);
    return res.status(500).json({ error: serverErrorText(req, error, fallback) });
  };
  const requireCorpusDownloadAccess = (req, res, next) => {
    const token = String(req.query?.ticket || '').trim();
    if (!token) {
      return requireAuthMiddleware(req, res, next);
    }
    const ticket = corpusDownloadTickets.get(token);
    const itemId = coerceInt(req.params?.id, null);
    if (!ticket || !Number.isFinite(itemId) || Number(ticket.itemId) !== Number(itemId)) {
      return res.status(401).json({ error: 'Invalid or expired download ticket' });
    }
    if (isStubMode() && Number(ticket.userId) === 0) {
      req.user = { id: 0, username: 'stub', last_corpus_id: null };
      req.corpusId = ticket.corpusId || null;
      return next();
    }
    const user = getUserById(authDb, ticket.userId);
    if (!user) {
      corpusDownloadTickets.revoke(token);
      return res.status(401).json({ error: 'Unknown user' });
    }
    const corpusId = ticket.corpusId ?? ensureLastCorpus(authDb, user, authConfig);
    const corpusRole = resolveCorpusRole(authDb, user, corpusId, authConfig);
    if (!corpusRole) {
      return res.status(403).json({ error: 'No access to this corpus' });
    }
    req.user = user;
    req.corpusId = corpusId;
    req.corpusRole = corpusRole;
    return next();
  };
  const requireUpstreamDownloadAccess = (req, res, next) => {
    const token = String(req.query?.ticket || '').trim();
    if (!token) {
      return res.status(401).json({ error: 'Missing download ticket' });
    }
    const ticket = upstreamDownloadTickets.get(token);
    const itemId = coerceInt(req.params?.workId, null);
    const targetId = String(req.params?.id || '').trim();
    if (
      !ticket ||
      !Number.isFinite(itemId) ||
      Number(ticket.itemId) !== Number(itemId) ||
      String(ticket.targetId || '') !== targetId
    ) {
      return res.status(401).json({ error: 'Invalid or expired download ticket' });
    }
    if (isStubMode() && Number(ticket.userId) === 0) {
      req.user = { id: 0, username: 'stub', last_corpus_id: null };
      req.upstreamTargetId = targetId;
      return next();
    }
    const user = getUserById(authDb, ticket.userId);
    if (!user) {
      upstreamDownloadTickets.revoke(token);
      return res.status(401).json({ error: 'Unknown user' });
    }
    req.user = user;
    req.upstreamTargetId = targetId;
    return next();
  };
  const hasWorkerAccess = (req) => {
    if (isStubMode()) return true;
    const role = resolveCorpusRole(authDb, req.user, req.corpusId, authConfig);
    return role === 'admin' || role === 'owner' || role === 'editor';
  };
  const hasAdminWorkerAccess = (req) => {
    if (isStubMode()) return true;
    return isAdminUser(req.user, authConfig);
  };
  const requireCorpusWriteAccess = (req, res, next) => {
    if (isStubMode()) return next();
    if (!Number.isFinite(Number(req.corpusId)) || Number(req.corpusId) <= 0) {
      return res.status(403).json({ error: 'Select a corpus before changing corpus data' });
    }
    if (!hasWorkerAccess(req)) {
      return res.status(403).json({ error: 'Only corpus owners or editors can change corpus data' });
    }
    return next();
  };
  // The search preview and launch (FE-62), the seed import and the
  // bibliography extraction (FE-65b) carry the corpus the user submitted
  // from: a corpus switch saved meanwhile must not move them. The caller's
  // access to that corpus is then checked by requireCorpusWriteAccess.
  const bindSubmittedCorpus = (req, res, next) => {
    if (isStubMode()) return next();
    const submitted = req.body?.corpusId;
    if (submitted === undefined || submitted === null) return next();
    const corpusId = normalizeCorpusId(submitted);
    if (!corpusId) return res.status(400).json({ error: 'Invalid corpusId' });
    req.corpusId = corpusId;
    req.corpusRole = resolveCorpusRole(authDb, req.user, corpusId, authConfig);
    return next();
  };
  // Corpus-scoped readers treat a null corpusId as "all corpora", so every
  // read route that hands them req.corpusId needs a resolved, accessible corpus.
  // Resolves the caller's role on getCorpusId(req) and sets req.corpusRole;
  // on failure sends the 403 itself and returns null.
  const resolveRequestCorpusRole = (req, res, getCorpusId) => {
    const corpusId = getCorpusId(req);
    if (corpusId === null || corpusId === undefined) {
      res.status(403).json({ error: 'Select a corpus first' });
      return null;
    }
    const corpusRole = resolveCorpusRole(authDb, req.user, corpusId, authConfig);
    if (!corpusRole) {
      res.status(403).json({ error: 'No access to this corpus' });
      return null;
    }
    req.corpusRole = corpusRole;
    return corpusRole;
  };
  const requireCorpusMember = (getCorpusId = (req) => req.corpusId) => (req, res, next) => {
    if (isStubMode()) return next();
    if (!resolveRequestCorpusRole(req, res, getCorpusId)) return undefined;
    return next();
  };
  // Like requireCorpusMember, but the member's role must also be in `roles`
  // (the admin always passes); `forbiddenError` is the body for a member
  // whose role does not qualify.
  const requireCorpusRole = (
    roles,
    getCorpusId = (req) => req.corpusId,
    { forbiddenError = 'No access to this corpus' } = {}
  ) => (req, res, next) => {
    if (isStubMode()) return next();
    const corpusRole = resolveRequestCorpusRole(req, res, getCorpusId);
    if (!corpusRole) return undefined;
    if (corpusRole !== 'admin' && !roles.includes(corpusRole)) {
      return res.status(403).json({ error: forbiddenError });
    }
    return next();
  };
  // A Kantropos target is usable by the admin, or by a member holding one of
  // `roles` on a corpus currently assigned to that target.
  const canUseKantroposTarget = (user, targetId, { roles }) => {
    if (isStubMode()) return true;
    if (isAdminUser(user, authConfig)) return true;
    if (!user?.id || !targetId || !Array.isArray(roles) || roles.length === 0) return false;
    const placeholders = roles.map(() => '?').join(', ');
    return Boolean(
      authDb
        .prepare(
          `SELECT 1 FROM user_corpora uc
           JOIN corpus_kantropos_assignments a ON a.corpus_id = uc.corpus_id
           WHERE uc.user_id = ? AND a.target_id = ? AND uc.role IN (${placeholders})
           LIMIT 1`
        )
        .get(user.id, String(targetId), ...roles)
    );
  };
  const corpusIdFromParams = (req) => Number(req.params.id);
  const requireCurrentCorpusMember = requireCorpusMember();
  // Snapshot keys are client-addressable, so the cluster/file routes decide
  // from the snapshot's own scope.json: no sidecar or the merged (null) view
  // is admin only, a corpus snapshot needs membership of that corpus.
  const canReadGraph3dScope = (req, scope) => {
    if (isStubMode()) return true;
    if (!scope || scope.corpusId === null) return isAdminUser(req.user, authConfig);
    return Boolean(resolveCorpusRole(authDb, req.user, scope.corpusId, authConfig));
  };
  const requireGraph3dScopeAccess = (req, res, next) => {
    const key = String(req.params.snapshotKey || '').trim();
    if (!/^[a-f0-9]{20}$/.test(key)) return next();
    const scope = readGraph3dScope(key);
    if (!canReadGraph3dScope(req, scope)) {
      // Admin-only scopes (merged view, no sidecar) vs. a specific foreign corpus.
      const adminOnly = !scope || scope.corpusId === null;
      return res.status(403).json({ error: adminOnly ? 'Admin access required' : 'No access to this corpus' });
    }
    return next();
  };
  // The snapshot route's effective corpus: an explicit corpus_id needs a role
  // on it; 'all'/absent is the merged view for the admin and the current
  // corpus for everyone else. Sends the 403 itself and returns undefined.
  const resolveGraph3dCorpusId = (req, res, requestedCorpusId) => {
    if (requestedCorpusId === null && isAdminUser(req.user, authConfig)) return null;
    const getCorpusId = requestedCorpusId === null ? (r) => r.corpusId : () => requestedCorpusId;
    if (!resolveRequestCorpusRole(req, res, getCorpusId)) return undefined;
    return getCorpusId(req);
  };
  // ?global=1 is admin-gated inside the handler and reads every corpus on
  // purpose; every other request is scoped to the current corpus.
  const requireCorpusMemberUnlessGlobal = (req, res, next) => {
    if (String(req.query?.global || '').trim() === '1') return next();
    return requireCurrentCorpusMember(req, res, next);
  };

  // Ensure uploads directory exists (already present, keeping for clarity)
  const uploadDir = UPLOADS_DIR;
  if (!fs.existsSync(uploadDir)) {
    fs.mkdirSync(uploadDir, { recursive: true });
  }

  function parseSqliteTimestampToMs(value) {
    const text = String(value || '').trim();
    if (!text) return null;
    const normalized = text.includes('T') ? text : text.replace(' ', 'T');
    const withZone = /[zZ]|[+-]\d{2}:\d{2}$/.test(normalized) ? normalized : `${normalized}Z`;
    const ms = Date.parse(withZone);
    return Number.isFinite(ms) ? ms : null;
  }

  function readPipelineDaemonStatus() {
    const staleAfterSeconds = Math.max(5, coerceInt(process.env.RAG_FEEDER_DAEMON_STALE_SECONDS, 15) || 15);
    if (!tableExists(authDb, 'daemon_heartbeat')) {
      return {
        online: false,
        worker_id: null,
        status: 'unknown',
        last_seen_at: null,
        stale_after_seconds: staleAfterSeconds,
      };
    }

    const rows = cachedStatement(
      authDb,
      `SELECT daemon_name, worker_id, status, details_json, last_seen_at
       FROM daemon_heartbeat
       WHERE daemon_name IN ('pipeline', 'enrich', 'download')`
    ).all();

    if (!rows || rows.length === 0) {
      return {
        online: false,
        worker_id: null,
        status: 'offline',
        details: null,
        last_seen_at: null,
        stale_after_seconds: staleAfterSeconds,
      };
    }
    const nowMs = Date.now();
    const workers = {};
    let anyOnline = false;
    let latestLastSeen = null;
    let latestWorker = null;
    for (const row of rows) {
      const lastSeenMs = parseSqliteTimestampToMs(row.last_seen_at);
      const online = Number.isFinite(lastSeenMs) ? nowMs - lastSeenMs <= staleAfterSeconds * 1000 : false;
      let details = null;
      try {
        details = row.details_json ? JSON.parse(row.details_json) : null;
      } catch (error) {
        details = null;
      }
      workers[row.daemon_name] = {
        online,
        worker_id: row.worker_id || null,
        status: row.status || (online ? 'online' : 'offline'),
        details,
        last_seen_at: row.last_seen_at || null,
      };
      if (online) anyOnline = true;
      if (!latestLastSeen || String(row.last_seen_at || '') > String(latestLastSeen)) {
        latestLastSeen = row.last_seen_at || null;
        latestWorker = workers[row.daemon_name];
      }
    }
    return {
      online: anyOnline,
      worker_id: latestWorker?.worker_id || null,
      status: latestWorker?.status || (anyOnline ? 'online' : 'offline'),
      details: latestWorker?.details || null,
      last_seen_at: latestWorker?.last_seen_at || null,
      workers,
      stale_after_seconds: staleAfterSeconds,
    };
  }

  // Heartbeat details are global and may name another corpus's job (job id,
  // corpus id, raw exception text). Non-admins keep the health fields and the
  // details of jobs in their own corpora; any other details shrink to `state`.
  function daemonStatusForRequest(req) {
    const status = readPipelineDaemonStatus();
    if (isStubMode() || isAdminUser(req.user, authConfig) || !status.workers) return status;
    const memberCorpusIds = new Set(
      cachedStatement(authDb, 'SELECT corpus_id FROM user_corpora WHERE user_id = ?')
        .all(req.user?.id)
        .map((row) => Number(row.corpus_id))
    );
    const redact = (details) => {
      if (!details || typeof details !== 'object') return null;
      const corpusId = Number(details.corpus_id);
      if (Number.isFinite(corpusId) && memberCorpusIds.has(corpusId)) return details;
      return details.state ? { state: details.state } : null;
    };
    const workers = {};
    let latestWorker = null;
    for (const [name, worker] of Object.entries(status.workers)) {
      workers[name] = { ...worker, details: redact(worker.details) };
      if (!latestWorker || String(worker.last_seen_at || '') > String(latestWorker.last_seen_at || '')) {
        latestWorker = workers[name];
      }
    }
    return { ...status, details: latestWorker?.details || null, workers };
  }

  function readWorkerBacklogSummary(corpusId) {
    const scopedCorpusId = corpusId ?? null;
    const empty = {
      corpus_id: scopedCorpusId,
      raw_pending: 0, enriching: 0, matched: 0, queued_download: 0,
      downloading: 0, downloaded: 0, failed_enrichment: 0, failed_download: 0,
    };
    if (!tableExists(authDb, 'works')) return empty;
    try {
      const c = bucketCounts(readWorkStateCounts(authDb, scopedCorpusId));
      return {
        corpus_id: scopedCorpusId,
        // Backlog summary: raw_pending = pending only (ingest stats count pending + in_progress).
        raw_pending: c.pending_only,
        enriching: c.in_progress,
        matched: c.matched_not_requested,
        queued_download: c.queued,
        downloading: c.downloading,
        downloaded: c.downloaded,
        failed_enrichment: c.failed_meta,
        failed_download: c.failed_dl,
      };
    } catch (error) {
      return empty;
    }
  }

  function findExistingPipelineJob(jobType, corpusId, statuses = ['pending', 'running']) {
    if (!statuses.length) return null;
    const placeholders = statuses.map(() => '?').join(', ');
    return authDb
      .prepare(
        `SELECT id, status
         FROM pipeline_jobs
         WHERE job_type = ?
           AND corpus_id IS ?
           AND status IN (${placeholders})
         ORDER BY created_at ASC, id ASC
         LIMIT 1`
      )
      .get(String(jobType), corpusId ?? null, ...statuses);
  }

  function enqueuePipelineJob(corpusId, jobType, parameters = {}, { dedupeStatuses = [] } = {}) {
    const tx = authDb.transaction(() => {
      const existing = dedupeStatuses.length
        ? findExistingPipelineJob(jobType, corpusId, dedupeStatuses)
        : null;
      if (existing) {
        return Number(existing.id);
      }
      return Number(
        authDb
          .prepare(
            "INSERT INTO pipeline_jobs (corpus_id, job_type, status, parameters_json) VALUES (?, ?, 'pending', ?)"
          )
          .run(corpusId ?? null, String(jobType), JSON.stringify(parameters || {}))
          .lastInsertRowid
      );
    });
    return tx();
  }

  const extractionQueueStates = new Map();

  function extractionQueueKey(corpusId) {
    return corpusId == null ? '__none__' : String(corpusId);
  }

  function getOrInitExtractionQueueState(corpusId) {
    const key = extractionQueueKey(corpusId);
    let state = extractionQueueStates.get(key);
    if (!state) {
      state = {
        running: false,
        pending: 0,
        tail: Promise.resolve(),
      };
      extractionQueueStates.set(key, state);
    }
    return state;
  }

  function enqueueExtractionTask(corpusId, task) {
    const key = extractionQueueKey(corpusId);
    const state = getOrInitExtractionQueueState(corpusId);
    const queued = state.running || state.pending > 0;
    const queuePosition = queued ? state.pending + (state.running ? 1 : 0) : 0;
    state.pending += 1;

    const run = state.tail
      .catch(() => {})
      .then(async () => {
        state.pending = Math.max(0, state.pending - 1);
        state.running = true;
        try {
          await task();
        } catch (error) {
          console.error(`[extraction-queue] Extraction task failed for corpus=${key}:`, error);
        } finally {
          state.running = false;
          if (!state.running && state.pending === 0) {
            state.tail = Promise.resolve();
            extractionQueueStates.delete(key);
          }
        }
      });

    state.tail = run;
    return { queued, queuePosition };
  }

  // Middleware
  // Configure CORS to allow requests specifically from the frontend origin
  const allowedOrigins = (process.env.RAG_FEEDER_FRONTEND_ORIGIN || 'http://localhost:5175,http://localhost:3000')
    .split(',')
    .map((origin) => origin.trim())
    .filter(Boolean);
  for (const localOrigin of ['http://127.0.0.1:5175', 'http://localhost:5175']) {
    if (!allowedOrigins.includes(localOrigin)) allowedOrigins.push(localOrigin);
  }
  const corsOptions = {
    origin(origin, callback) {
      if (!origin || allowedOrigins.includes(origin)) {
        callback(null, true);
      } else {
        callback(new Error('Not allowed by CORS'));
      }
    },
    optionsSuccessStatus: 200 // Some legacy browsers (IE11, various SmartTVs) choke on 204
  };
  app.use(cors(corsOptions));
  app.use(express.json());

  // One transaction: a failure leaves neither a user without a corpus nor a
  // corpus without its owner row.
  function createUserWithDefaultCorpus({ username, passwordHash, email = null, accountStatus = 'active', invitedByUserId = null }) {
    return authDb.transaction(() => insertUserWithDefaultCorpus({ username, passwordHash, email, accountStatus, invitedByUserId }))();
  }

  function insertUserWithDefaultCorpus({ username, passwordHash, email, accountStatus, invitedByUserId }) {
    const result = authDb
      .prepare(
        `INSERT INTO users (username, password_hash, email, account_status, invited_by_user_id, invited_at)
         VALUES (?, ?, ?, ?, ?, CASE WHEN ? IS NOT NULL THEN CURRENT_TIMESTAMP ELSE NULL END)`
      )
      .run(username, passwordHash, canonicalEmail(email), accountStatus, invitedByUserId, invitedByUserId);
    const userId = Number(result.lastInsertRowid);
    const corpus = authDb
      .prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)')
      .run(defaultCorpusNameForUsername(username), userId);
    const corpusId = Number(corpus.lastInsertRowid);
    authDb
      .prepare("INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, 'owner')")
      .run(userId, corpusId);
    authDb.prepare('UPDATE users SET last_corpus_id = ? WHERE id = ?').run(corpusId, userId);
    return { userId, corpusId };
  }

  async function sendInviteEmail({ userId, username, email, invitedByUserId = null }) {
    const token = generateOpaqueToken();
    const tokenHash = hashOpaqueToken(token);
    authDb.prepare('DELETE FROM auth_invite_tokens WHERE user_id = ? AND used_at IS NULL').run(userId);
    authDb
      .prepare(
        `INSERT INTO auth_invite_tokens (user_id, email, token_hash, expires_at, created_by_user_id)
         VALUES (?, ?, ?, ?, ?)`
      )
      .run(userId, canonicalEmail(email), tokenHash, timestampPlusHours(72), invitedByUserId);
    const inviteUrl = `${FRONTEND_URL}/#/accept-invite?token=${encodeURIComponent(token)}`;
    const { subject, html, text } = tokenMailContent({ kind: 'invite', username, url: inviteUrl });
    const delivery = await sendTransactionalMail({ to: canonicalEmail(email), subject, html, text }, mailTransport);
    return { token, inviteUrl, messageId: delivery?.messageId || null };
  }

  async function sendPasswordResetEmail({ userId, username, email }) {
    const token = generateOpaqueToken();
    const tokenHash = hashOpaqueToken(token);
    authDb.prepare('DELETE FROM password_reset_tokens WHERE user_id = ? AND used_at IS NULL').run(userId);
    authDb
      .prepare(
        `INSERT INTO password_reset_tokens (user_id, email, token_hash, expires_at)
         VALUES (?, ?, ?, ?)`
      )
      .run(userId, canonicalEmail(email), tokenHash, timestampPlusHours(2));
    const resetUrl = `${FRONTEND_URL}/#/reset-password?token=${encodeURIComponent(token)}`;
    const { subject, html, text } = tokenMailContent({ kind: 'reset', username, url: resetUrl });
    const delivery = await sendTransactionalMail({ to: canonicalEmail(email), subject, html, text }, mailTransport);
    return { token, resetUrl, messageId: delivery?.messageId || null };
  }

  // --- Auth endpoints ---
  app.post('/api/auth/login', async (req, res) => {
    const { username, password } = req.body || {};
    const name = typeof username === 'string' ? username.trim() : '';
    if (!name || typeof password !== 'string') {
      return res.status(400).json({ error: 'Missing username or password' });
    }
    // The exact name first, so a legacy account stored with surrounding
    // whitespace still signs in; the trimmed name only when that finds no row.
    let user;
    try {
      const lookup = authDb.prepare(
        'SELECT id, username, email, password_hash, account_status, last_corpus_id FROM users WHERE username = ?'
      );
      user = lookup.get(username);
      if (!user && name !== username) user = lookup.get(name);
    } catch (error) {
      console.error('[auth login] User lookup failed:', error);
      return res.status(500).json({ error: 'Login failed' });
    }
    // Every name gets the same 429 after the same failures. A resolved account
    // is keyed by its id in the uncapped map (flooding junk names cannot evict
    // it, and two rows such as 'dup' and ' dup ' never share a counter); a name
    // with no row is keyed by the trimmed name in the capped map.
    const gate = user
      ? signInLimiter.reserve(`id:${user.id}`, { known: true })
      : signInLimiter.reserve(name);
    if (!gate.allowed) {
      const minutes = Math.ceil(gate.retryAfterSeconds / 60);
      res.set('Retry-After', String(gate.retryAfterSeconds));
      return res.status(429).json({
        error: `Too many failed sign-ins for this account. Try again in ${minutes} ${minutes === 1 ? 'minute' : 'minutes'}.`,
      });
    }
    if (user?.account_status === 'invited') {
      signInLimiter.fail(gate.ticket);
      return res.status(403).json({ error: 'Invitation pending. Use the link from your email to set your password.' });
    }
    if (!user) {
      signInLimiter.fail(gate.ticket);
      return res.status(401).json({ error: 'Invalid credentials' });
    }
    let valid = false;
    try {
      valid = await getPasswordHasher().compare(password, user.password_hash);
    } catch (error) {
      signInLimiter.refund(gate.ticket);
      if (answerHasherBusy(res, error)) return undefined;
      console.error('[auth login] Password check failed:', error);
      return res.status(500).json({ error: 'Login failed' });
    }
    if (!valid) {
      signInLimiter.fail(gate.ticket);
      return res.status(401).json({ error: 'Invalid credentials' });
    }
    signInLimiter.succeed(gate.ticket);
    const lastCorpusId = ensureLastCorpus(authDb, user, authConfig);
    return res.json({
      token: issueAuthToken(user, authConfig),
      user: authUserPayload(user, lastCorpusId, authConfig),
    });
  });

  const requireAdminMiddleware = (req, res, next) => {
    if (!isAdminUser(req.user, authConfig)) {
      return res.status(403).json({ error: 'Admin access required' });
    }
    return next();
  };

  app.get('/api/admin/settings', requireAuthMiddleware, requireAdminMiddleware, (req, res) => {
    try {
      const stored = readAppSettings(authDb);
      const settings = {};
      for (const def of APP_SETTING_DEFS) {
        if (def.secret) {
          // Never echo a secret back — the UI shows "set"/"not set" and can
          // only replace it.
          settings[def.key] = { is_set: Boolean(stored[def.key]), env_fallback: Boolean(process.env[def.env]) };
        } else {
          settings[def.key] = { value: stored[def.key] || '', env_fallback: process.env[def.env] || '' };
        }
      }
      return res.json({ settings });
    } catch (error) {
      return sendServerError(req, res, '/api/admin/settings GET', error, 'Failed to load settings');
    }
  });

  app.put('/api/admin/settings', requireAuthMiddleware, requireAdminMiddleware, (req, res) => {
    const updates = req.body?.settings;
    if (!updates || typeof updates !== 'object') {
      return res.status(400).json({ error: 'Missing settings object' });
    }
    const unknown = Object.keys(updates).filter((key) => !APP_SETTING_BY_KEY.has(key));
    if (unknown.length > 0) {
      return res.status(400).json({ error: `Unknown setting(s): ${unknown.join(', ')}` });
    }
    // Numeric settings: the worker parses them with int(), so the stored text
    // must be a plain decimal integer. Integral spellings ("2.0", "1e1") are
    // normalized rather than rejected, since the previous validator accepted
    // them. An empty value or null (what a cleared number input binds to)
    // clears the override.
    for (const key of ['openalex_rps', 'search_warn_threshold']) {
      if (!(key in updates)) continue;
      const raw = updates[key];
      if (raw === null || raw === undefined || String(raw).trim() === '') {
        updates[key] = '';
        continue;
      }
      const parsed = Number(String(raw).trim());
      // Safe integers only: String(1e21) is "1e+21", which int() rejects.
      if (!Number.isSafeInteger(parsed) || parsed <= 0) {
        return res.status(400).json({ error: `${key} must be a positive integer` });
      }
      updates[key] = String(parsed);
    }
    try {
      const upsert = authDb.prepare(
        `INSERT INTO app_settings (key, value, updated_by_user_id, updated_at)
         VALUES (?, ?, ?, CURRENT_TIMESTAMP)
         ON CONFLICT(key) DO UPDATE SET
           value = excluded.value,
           updated_by_user_id = excluded.updated_by_user_id,
           updated_at = CURRENT_TIMESTAMP`
      );
      const remove = authDb.prepare('DELETE FROM app_settings WHERE key = ?');
      const apply = authDb.transaction((entries) => {
        for (const [key, raw] of entries) {
          const value = String(raw ?? '').trim();
          // An empty value clears the override and falls back to the
          // environment, rather than storing an empty string.
          if (value) upsert.run(key, value, req.user.id);
          else remove.run(key);
        }
      });
      apply(Object.entries(updates));
      return res.json({ saved: true });
    } catch (error) {
      return sendServerError(req, res, '/api/admin/settings PUT', error, 'Failed to save settings');
    }
  });

  app.post('/api/auth/register', async (req, res) => {
    if (!isStubMode()) {
      return res.status(404).json({ error: 'Not found' });
    }
    const { username, password, email } = req.body || {};
    if (!username || !password || !email) {
      return res.status(400).json({ error: 'Missing username, password, or email' });
    }
    const normalizedEmail = canonicalEmail(email);
    if (!normalizedEmail || !normalizedEmail.includes('@')) {
      return res.status(400).json({ error: 'Invalid email address' });
    }
    // Hash before the duplicate checks, so the checks and the insert run
    // without an await between them.
    let hash;
    try {
      hash = await getPasswordHasher().hash(password, 10);
    } catch (error) {
      if (answerHasherBusy(res, error)) return undefined;
      throw error;
    }
    const existing = authDb.prepare('SELECT id FROM users WHERE username = ?').get(username);
    if (existing) {
      return res.status(409).json({ error: 'User already exists' });
    }
    const existingEmail = authDb.prepare('SELECT id FROM users WHERE email = ? COLLATE NOCASE').get(normalizedEmail);
    if (existingEmail) {
      return res.status(409).json({ error: 'Email already exists' });
    }
    const { userId } = createUserWithDefaultCorpus({
      username,
      passwordHash: hash,
      email: normalizedEmail,
      accountStatus: 'active',
    });
    authDb.prepare('UPDATE users SET email_verified_at = CURRENT_TIMESTAMP, password_set_at = CURRENT_TIMESTAMP WHERE id = ?').run(userId);
    return res.status(201).json({ id: userId, username, email: normalizedEmail });
  });

  app.post('/api/auth/invitations', requireAuthMiddleware, async (req, res) => {
    if (!isAdminUser(req.user, authConfig)) {
      return res.status(403).json({ error: 'Only admins can create invited users' });
    }
    const username = String(req.body?.username || '').trim();
    const email = canonicalEmail(req.body?.email);
    if (!username || !email || !email.includes('@')) {
      return res.status(400).json({ error: 'Missing or invalid username/email' });
    }
    // Hash before the duplicate checks, so the checks and the insert run
    // without an await between them.
    let placeholderHash;
    try {
      placeholderHash = await getPasswordHasher().hash(generateOpaqueToken(), 10);
    } catch (error) {
      if (answerHasherBusy(res, error)) return undefined;
      console.error('[auth invite] Failed:', error);
      return res.status(500).json({ error: error?.message || 'Failed to create invitation' });
    }
    if (authDb.prepare('SELECT id FROM users WHERE username = ?').get(username)) {
      return res.status(409).json({ error: 'User already exists' });
    }
    if (authDb.prepare('SELECT id FROM users WHERE email = ? COLLATE NOCASE').get(email)) {
      return res.status(409).json({ error: 'Email already exists' });
    }
    try {
      const { userId } = createUserWithDefaultCorpus({
        username,
        passwordHash: placeholderHash,
        email,
        accountStatus: 'invited',
        invitedByUserId: req.user.id,
      });
      let delivery;
      try {
        delivery = await sendInviteEmail({ userId, username, email, invitedByUserId: req.user.id });
      } catch (error) {
        error.userId = userId;
        throw error;
      }
      return res.status(201).json({
        invited: true,
        user_id: userId,
        username,
        email,
        preview_url: delivery.inviteUrl,
      });
    } catch (error) {
      console.error('[auth invite] Failed:', error);
      if (error?.userId) {
        try {
          cleanupInvitedUser(authDb, error.userId);
        } catch (cleanupError) {
          console.error('[auth invite] Cleanup failed:', cleanupError);
        }
      }
      return res.status(500).json({ error: error?.message || 'Failed to create invitation' });
    }
  });

  app.post('/api/auth/accept-invite', async (req, res) => {
    const token = String(req.body?.token || '').trim();
    const password = String(req.body?.password || '');
    if (!token || !password || password.length < 8) {
      return res.status(400).json({ error: 'Missing token or password too short' });
    }
    const tokenHash = hashOpaqueToken(token);
    const tokenRow = authDb
      .prepare(
        `SELECT it.id, it.user_id, it.email, u.username, u.last_corpus_id
         FROM auth_invite_tokens it
         JOIN users u ON u.id = it.user_id
         WHERE it.token_hash = ?
           AND it.used_at IS NULL
           AND datetime(it.expires_at) > datetime('now')`
      )
      .get(tokenHash);
    if (!tokenRow) {
      return res.status(400).json({ error: 'Invite link is invalid or expired' });
    }
    let passwordHash;
    try {
      passwordHash = await getPasswordHasher().hash(password, 10);
    } catch (error) {
      if (answerHasherBusy(res, error)) return undefined;
      throw error;
    }
    // The token is consumed first, conditionally: a submission that raced this
    // one through the hash finds it used and changes nothing.
    try {
      authDb.transaction(() => {
        const consumed = authDb
          .prepare(
            `UPDATE auth_invite_tokens SET used_at = CURRENT_TIMESTAMP
             WHERE id = ? AND used_at IS NULL AND datetime(expires_at) > datetime('now')`
          )
          .run(tokenRow.id);
        if (consumed.changes !== 1) throw spentTokenError();
        authDb
          .prepare(
            `UPDATE users
             SET password_hash = ?, account_status = 'active', password_set_at = CURRENT_TIMESTAMP,
                 email_verified_at = COALESCE(email_verified_at, CURRENT_TIMESTAMP)
             WHERE id = ?`
          )
          .run(passwordHash, tokenRow.user_id);
      })();
    } catch (error) {
      if (error?.code === 'TOKEN_SPENT') {
        return res.status(400).json({ error: 'Invite link is invalid or expired' });
      }
      throw error;
    }
    const user = authDb
      .prepare('SELECT id, username, email, account_status, last_corpus_id FROM users WHERE id = ?')
      .get(tokenRow.user_id);
    const lastCorpusId = ensureLastCorpus(authDb, user, authConfig);
    return res.json({
      accepted: true,
      token: issueAuthToken(user, authConfig),
      user: authUserPayload(user, lastCorpusId, authConfig),
    });
  });

  app.post('/api/auth/forgot-password', async (req, res) => {
    const email = canonicalEmail(req.body?.email);
    if (!email || !email.includes('@')) {
      return res.status(400).json({ error: 'Enter a valid email address' });
    }
    const user = authDb
      .prepare(
        `SELECT id, username, email, account_status
         FROM users
         WHERE email = ? COLLATE NOCASE`
      )
      .get(email);
    if (user && user.account_status === 'active') {
      try {
        await sendPasswordResetEmail({ userId: user.id, username: user.username, email: user.email });
      } catch (error) {
        console.error('[auth forgot-password] Failed:', error);
      }
    }
    return res.json({ sent: true });
  });

  app.post('/api/auth/reset-password', async (req, res) => {
    const token = String(req.body?.token || '').trim();
    const password = String(req.body?.password || '');
    if (!token || !password || password.length < 8) {
      return res.status(400).json({ error: 'Missing token or password too short' });
    }
    const tokenHash = hashOpaqueToken(token);
    const tokenRow = authDb
      .prepare(
        `SELECT prt.id, prt.user_id, u.username, u.email, u.last_corpus_id, u.account_status
         FROM password_reset_tokens prt
         JOIN users u ON u.id = prt.user_id
         WHERE prt.token_hash = ?
           AND prt.used_at IS NULL
           AND datetime(prt.expires_at) > datetime('now')`
      )
      .get(tokenHash);
    if (!tokenRow || tokenRow.account_status !== 'active') {
      return res.status(400).json({ error: 'Reset link is invalid or expired' });
    }
    let passwordHash;
    try {
      passwordHash = await getPasswordHasher().hash(password, 10);
    } catch (error) {
      if (answerHasherBusy(res, error)) return undefined;
      throw error;
    }
    // Consume the token first, conditionally (see accept-invite).
    try {
      authDb.transaction(() => {
        const consumed = authDb
          .prepare(
            `UPDATE password_reset_tokens SET used_at = CURRENT_TIMESTAMP
             WHERE id = ? AND used_at IS NULL AND datetime(expires_at) > datetime('now')`
          )
          .run(tokenRow.id);
        if (consumed.changes !== 1) throw spentTokenError();
        authDb
          .prepare('UPDATE users SET password_hash = ?, password_set_at = CURRENT_TIMESTAMP WHERE id = ?')
          .run(passwordHash, tokenRow.user_id);
      })();
    } catch (error) {
      if (error?.code === 'TOKEN_SPENT') {
        return res.status(400).json({ error: 'Reset link is invalid or expired' });
      }
      throw error;
    }
    const user = authDb
      .prepare('SELECT id, username, email, account_status, last_corpus_id FROM users WHERE id = ?')
      .get(tokenRow.user_id);
    const lastCorpusId = ensureLastCorpus(authDb, user, authConfig);
    return res.json({
      reset: true,
      token: issueAuthToken(user, authConfig),
      user: authUserPayload(user, lastCorpusId, authConfig),
    });
  });

  app.get('/api/auth/me', requireAuthMiddleware, (req, res) => {
    const corpora = listCorporaForUser(authDb, req.user.id);
    return res.json({
      user: authUserPayload(req.user, req.user.last_corpus_id, authConfig),
      corpora,
      boot_id: bootId,
    });
  });

  // --- Corpus management ---
  app.get('/api/corpora', requireAuthMiddleware, (req, res) => {
    const corpora = listCorporaForUser(authDb, req.user.id);
    return res.json({ corpora });
  });

  app.get('/api/kantropos/corpora', requireAuthMiddleware, async (_req, res) => {
    const corpora = await listKantroposCorporaOverview(authDb);
    return res.json({
      root_path: KANTROPOS_CORPORA_ROOT,
      corpora,
    });
  });

  app.get('/api/kantropos/corpora/:id/browse', requireAuthMiddleware, async (req, res) => {
    try {
      const targetId = String(req.params?.id || '').trim();
      if (!targetId) {
        return res.status(400).json({ error: 'Missing Kantropos corpus id' });
      }
      const payload = await buildKantroposBrowsePayload(authDb, targetId, {
        currentLimit: req.query?.current_limit ?? req.query?.currentLimit,
        pendingLimit: req.query?.pending_limit ?? req.query?.pendingLimit,
      });
      if (!payload) {
        return res.status(404).json({ error: 'Unknown Kantropos corpus target' });
      }
      return res.json(payload);
    } catch (error) {
      return sendServerError(req, res, '/api/kantropos/corpora/:id/browse', error, 'Failed to load Kantropos corpus browser data');
    }
  });

  app.post('/api/kantropos/corpora/:id/works/:workId/download-ticket', requireAuthMiddleware, (req, res) => {
    try {
      const targetId = String(req.params?.id || '').trim();
      const itemId = coerceInt(req.params?.workId, null);
      if (!targetId || !Number.isFinite(itemId) || itemId <= 0) {
        return res.status(400).json({ error: 'Invalid upstream work download request' });
      }
      const target = getKantroposTargetById(targetId);
      if (!target) {
        return res.status(404).json({ error: 'Unknown Kantropos corpus target' });
      }
      const metadataBibPath = String(path.join(String(target.path || ''), 'metadata.bib'));
      const row = authDb
        .prepare(
          `SELECT id
             FROM works
            WHERE id = ?
              AND origin_type = 'bibtex_import'
              AND origin_key = ?
              AND download_status = 'downloaded'
              AND COALESCE(file_path, '') <> ''
            LIMIT 1`
        )
        .get(itemId, metadataBibPath);
      if (!row) {
        return res.status(404).json({ error: 'Downloaded upstream file not found' });
      }
      const token = upstreamDownloadTickets.mint({ userId: req.user.id, targetId, itemId });
      return res.json({
        url: `/api/kantropos/corpora/${encodeURIComponent(targetId)}/works/${encodeURIComponent(String(itemId))}/file?ticket=${encodeURIComponent(token)}`,
        expires_in_seconds: upstreamDownloadTickets.ttlSeconds,
      });
    } catch (error) {
      return sendServerError(req, res, '/api/kantropos/corpora/:id/works/:workId/download-ticket', error, 'Failed to create upstream download ticket');
    }
  });

  app.get('/api/kantropos/corpora/:id/works/:workId/file', requireUpstreamDownloadAccess, (req, res) => {
    try {
      const targetId = String(req.params?.id || '').trim();
      const itemId = coerceInt(req.params?.workId, null);
      const target = getKantroposTargetById(targetId);
      if (!target || !Number.isFinite(itemId) || itemId <= 0) {
        return res.status(400).json({ error: 'Invalid upstream work download request' });
      }
      const metadataBibPath = String(path.join(String(target.path || ''), 'metadata.bib'));
      const row = authDb
        .prepare(
          `SELECT id, title, file_path, origin_key
             FROM works
            WHERE id = ?
              AND origin_type = 'bibtex_import'
              AND origin_key = ?
              AND download_status = 'downloaded'
            LIMIT 1`
        )
        .get(itemId, metadataBibPath);
      if (!row) {
        return res.status(404).json({ error: 'Downloaded upstream file not found' });
      }
      const filePath = resolveDownloadedFilePath(row.file_path, { originKey: row.origin_key });
      if (!filePath || !fs.existsSync(filePath)) {
        return res.status(404).json({ error: 'Downloaded upstream file is missing on disk' });
      }
      return res.download(filePath, path.basename(filePath));
    } catch (error) {
      return sendServerError(req, res, '/api/kantropos/corpora/:id/works/:workId/file', error, 'Failed to download upstream file');
    }
  });

  app.post('/api/scraper/runs', requireAuthMiddleware, (req, res) => {
    try {
      const sourceType = String(req.body?.sourceType || req.body?.source_type || '').trim();
      if (!['eurlex', 'expert_groups'].includes(sourceType)) {
        return res.status(400).json({ error: 'sourceType must be one of: eurlex, expert_groups' });
      }
      const query = req.body?.query && typeof req.body.query === 'object' ? req.body.query : {};
      if (sourceType === 'eurlex') {
        const hasQuery = ['fm_coded', 'dd_year', 'celex_id', 'lang', 'text_query', 'expert_query']
          .some((key) => String(query?.[key] || '').trim());
        if (!hasQuery) {
          return res.status(400).json({ error: 'EUR-Lex scrape requires at least one query field' });
        }
      }
      if (sourceType === 'expert_groups' && !String(query?.group_id || query?.query || '').trim()) {
        return res.status(400).json({ error: 'Expert Groups scrape requires group_id' });
      }

      const runId = Number(
        authDb
          .prepare(
            `INSERT INTO scraper_runs (source_type, query_json, status, requested_by_user_id)
             VALUES (?, ?, 'pending', ?)`
          )
          .run(sourceType, JSON.stringify(query), req.user.id)
          .lastInsertRowid
      );
      const jobType = sourceType === 'eurlex' ? 'scrape_eurlex' : 'scrape_expert_groups';
      const jobId = enqueuePipelineJob(null, jobType, {
        run_id: runId,
        artifacts_root: ARTIFACTS_DIR,
      });
      return res.status(201).json({ run: mapScraperRunRow(authDb.prepare('SELECT * FROM scraper_runs WHERE id = ?').get(runId)), job_id: jobId });
    } catch (error) {
      return sendServerError(req, res, '/api/scraper/runs', error, 'Failed to create scraper run');
    }
  });

  app.get('/api/scraper/runs', requireAuthMiddleware, (req, res) => {
    try {
      const limit = Math.max(1, Math.min(200, coerceInt(req.query?.limit, 50) || 50));
      const rows = authDb
        .prepare(
          `SELECT *
           FROM scraper_runs
           ORDER BY created_at DESC, id DESC
           LIMIT ?`
        )
        .all(limit);
      return res.json({ runs: rows.map(mapScraperRunRow) });
    } catch (error) {
      return sendServerError(req, res, '/api/scraper/runs GET', error, 'Failed to load scraper runs');
    }
  });

  app.get('/api/scraper/runs/:id', requireAuthMiddleware, (req, res) => {
    try {
      const runId = Number(req.params.id);
      if (!Number.isFinite(runId) || runId <= 0) {
        return res.status(400).json({ error: 'Invalid scraper run id' });
      }
      const run = authDb.prepare('SELECT * FROM scraper_runs WHERE id = ?').get(runId);
      if (!run) return res.status(404).json({ error: 'Scraper run not found' });
      const artifactRows = authDb
        .prepare(
          `SELECT *
           FROM scraper_artifacts
           WHERE run_id = ?
           ORDER BY id ASC`
        )
        .all(runId);
      return res.json({ run: mapScraperRunRow(run), artifacts: artifactRows.map(mapScraperArtifactRow) });
    } catch (error) {
      return sendServerError(req, res, '/api/scraper/runs/:id', error, 'Failed to load scraper run');
    }
  });

  app.post('/api/scraper/apply', requireAuthMiddleware, (req, res) => {
    try {
      const targetId = String(req.body?.targetId || req.body?.target_id || '').trim();
      if (!canUseKantroposTarget(req.user, targetId, { roles: ['owner', 'editor'] })) {
        return res.status(403).json({ error: 'No access to this Kantropos corpus' });
      }
      const target = getKantroposTargetById(targetId);
      if (!target) return res.status(400).json({ error: 'Unknown Kantropos corpus target' });

      const artifactIds = Array.isArray(req.body?.artifactIds || req.body?.artifact_ids)
        ? (req.body.artifactIds || req.body.artifact_ids)
          .map((value) => Number(value))
          .filter((value) => Number.isFinite(value) && value > 0)
        : [];
      const uniqueArtifactIds = [...new Set(artifactIds)];
      if (uniqueArtifactIds.length === 0) {
        return res.status(400).json({ error: 'No artifact ids supplied' });
      }

      const targetPath = path.resolve(String(target.path || ''));
      const configuredPath = path.resolve(String(target.path || ''));
      if (!targetPath || targetPath !== configuredPath) {
        return res.status(400).json({ error: 'Invalid target path' });
      }
      if (!fs.existsSync(targetPath) || !fs.statSync(targetPath).isDirectory()) {
        return res.status(400).json({ error: 'Configured target directory does not exist' });
      }
      const metadataBibPath = path.join(targetPath, 'metadata.bib');
      const existingBib = fs.existsSync(metadataBibPath) ? fs.readFileSync(metadataBibPath, 'utf8') : '';
      const existingKeys = parseBibtexKeys(existingBib);
      const appendedEntries = [];
      const details = [];
      const draftStamp = `${safeTimestampForFilename()}-${crypto.randomBytes(4).toString('hex')}`;
      const draftBaseDir = path.join(BIB_OUTPUT_DIR, 'upstream-drafts');
      const draftDir = path.join(draftBaseDir, `${target.id}-${draftStamp}`);
      const draftFilesDir = path.join(draftDir, 'files');
      const backupBibPath = path.join(draftDir, 'metadata.original.bib');
      const generatedBibPath = path.join(draftDir, 'metadata.bib');
      let appliedCount = 0;
      let skippedCount = 0;
      let errorCount = 0;

      const placeholders = uniqueArtifactIds.map(() => '?').join(', ');
      const artifacts = authDb
        .prepare(
          `SELECT *
           FROM scraper_artifacts
           WHERE id IN (${placeholders})
           ORDER BY id ASC`
        )
        .all(...uniqueArtifactIds);
      const foundIds = new Set(artifacts.map((row) => Number(row.id)));
      for (const id of uniqueArtifactIds) {
        if (!foundIds.has(id)) {
          errorCount += 1;
          details.push({ artifact_id: id, status: 'error', reason: 'artifact_not_found' });
        }
      }

      for (const artifact of artifacts) {
        const artifactId = Number(artifact.id);
        const key = String(artifact.bibtex_key || '').trim();
        const sourceType = String(artifact.source_type || '').trim();
        const sourceDir = scraperSourceDir(sourceType);
        const fileName = path.basename(String(artifact.file_name || path.basename(artifact.local_artifact_path || key)));
        const sourcePath = path.resolve(String(artifact.local_artifact_path || ''));
        const destDir = path.join(targetPath, 'scraper', sourceDir);
        const destPath = path.join(destDir, fileName);
        const relFilePath = path.posix.join('scraper', sourceDir, fileName);
        const destinationExists = fs.existsSync(destPath);

        if (!key) {
          errorCount += 1;
          details.push({ artifact_id: artifactId, status: 'error', reason: 'missing_bibtex_key' });
          continue;
        }
        if (existingKeys.has(key)) {
          skippedCount += 1;
          details.push({ artifact_id: artifactId, status: 'skipped', reason: 'bibtex_key_exists', bibtex_key: key });
          continue;
        }
        if (String(artifact.status || '') !== 'downloaded') {
          skippedCount += 1;
          details.push({ artifact_id: artifactId, status: 'skipped', reason: 'artifact_not_downloaded', bibtex_key: key });
          continue;
        }
        if ((!sourcePath || !fs.existsSync(sourcePath)) && !destinationExists) {
          errorCount += 1;
          details.push({ artifact_id: artifactId, status: 'error', reason: 'source_file_missing', bibtex_key: key });
          continue;
        }
        if (sourcePath && fs.existsSync(sourcePath) && fs.statSync(sourcePath).size <= 0) {
          errorCount += 1;
          details.push({ artifact_id: artifactId, status: 'error', reason: 'source_file_empty', bibtex_key: key });
          continue;
        }

        if (!destinationExists && sourcePath && fs.existsSync(sourcePath)) {
          const stagedFilePath = path.join(draftFilesDir, 'scraper', sourceDir, fileName);
          const stagedSidecarPath = path.join(draftFilesDir, 'scraper', sourceDir, `${path.basename(fileName, path.extname(fileName))}.json`);
          fs.mkdirSync(path.dirname(stagedFilePath), { recursive: true });
          fs.copyFileSync(sourcePath, stagedFilePath);
          fs.writeFileSync(stagedSidecarPath, artifact.raw_metadata_json || '{}', 'utf8');
        }
        const bibtexEntry = buildScraperBibtexEntry(artifact, relFilePath);
        appendedEntries.push(bibtexEntry);
        existingKeys.add(key);
        appliedCount += 1;
        details.push({
          artifact_id: artifactId,
          status: 'staged',
          bibtex_key: key,
          file: relFilePath,
          destination_file_exists: destinationExists,
        });
        authDb
          .prepare('UPDATE scraper_artifacts SET bibtex_entry = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?')
          .run(bibtexEntry, artifactId);
      }

      if (appendedEntries.length > 0) {
        fs.mkdirSync(draftDir, { recursive: true });
        fs.writeFileSync(backupBibPath, existingBib, 'utf8');
        fs.writeFileSync(generatedBibPath, appendBibtexEntries(existingBib, appendedEntries), 'utf8');
      }

      const eventId = Number(
        authDb
          .prepare(
            `INSERT INTO scraper_apply_events (
               target_id, target_path, user_id, artifact_ids_json,
               applied_count, skipped_count, error_count, details_json,
               generated_bib_path, backup_bib_path, draft_dir
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
          )
          .run(
            target.id,
            targetPath,
            req.user.id,
            JSON.stringify(uniqueArtifactIds),
            appliedCount,
            skippedCount,
            errorCount,
            JSON.stringify(details),
            appendedEntries.length > 0 ? generatedBibPath : null,
            appendedEntries.length > 0 ? backupBibPath : null,
            appendedEntries.length > 0 ? draftDir : null
          )
          .lastInsertRowid
      );
      return res.json({
        event_id: eventId,
        mode: 'draft',
        applied_count: appliedCount,
        skipped_count: skippedCount,
        error_count: errorCount,
        details,
        generated_bib_url: appendedEntries.length > 0 ? `/api/scraper/apply-events/${encodeURIComponent(String(eventId))}/metadata-bib` : '',
      });
    } catch (error) {
      return sendServerError(req, res, '/api/scraper/apply', error, 'Failed to apply scraper artifacts');
    }
  });

  app.get('/api/scraper/apply-events/:id/metadata-bib', requireAuthMiddleware, (req, res) => {
    try {
      const eventId = Number(req.params.id);
      if (!Number.isFinite(eventId) || eventId <= 0) {
        return res.status(400).json({ error: 'Invalid apply event id' });
      }
      const row = authDb
        .prepare('SELECT generated_bib_path, target_id, user_id FROM scraper_apply_events WHERE id = ?')
        .get(eventId);
      if (!row) {
        return res.status(404).json({ error: 'Generated metadata.bib draft not found' });
      }
      const isApplier = row.user_id !== null && Number(row.user_id) === Number(req.user?.id);
      if (!isApplier && !canUseKantroposTarget(req.user, row.target_id, { roles: ['owner', 'editor'] })) {
        return res.status(403).json({ error: 'No access to this Kantropos corpus' });
      }
      const generatedBibPath = String(row?.generated_bib_path || '').trim();
      if (!generatedBibPath) {
        return res.status(404).json({ error: 'Generated metadata.bib draft not found' });
      }
      if (!ensureInsideDirectory(BIB_OUTPUT_DIR, generatedBibPath) || !fs.existsSync(generatedBibPath)) {
        return res.status(404).json({ error: 'Generated metadata.bib draft not found' });
      }
      res.setHeader('Content-Type', 'application/x-bibtex; charset=utf-8');
      return res.download(generatedBibPath, 'metadata.bib');
    } catch (error) {
      return sendServerError(req, res, '/api/scraper/apply-events/:id/metadata-bib', error, 'Failed to download generated metadata.bib');
    }
  });

  app.post('/api/corpora', requireAuthMiddleware, (req, res) => {
    const { name } = req.body || {};
    if (!name) {
      return res.status(400).json({ error: 'Missing corpus name' });
    }
    try {
      const corpusId = authDb.transaction(() => {
        const result = authDb
          .prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)')
          .run(name, req.user.id);
        const id = result.lastInsertRowid;
        authDb
          .prepare("INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, 'owner')")
          .run(req.user.id, id);
        authDb.prepare('UPDATE users SET last_corpus_id = ? WHERE id = ?').run(id, req.user.id);
        return id;
      })();
      return res.status(201).json({ id: corpusId, name });
    } catch (error) {
      return sendServerError(req, res, '/api/corpora POST', error, 'Failed to create corpus');
    }
  });

  app.post('/api/corpora/:id/select', requireAuthMiddleware, requireCorpusMember(corpusIdFromParams), (req, res) => {
    const corpusId = Number(req.params.id);
    authDb.prepare('UPDATE users SET last_corpus_id = ? WHERE id = ?').run(corpusId, req.user.id);
    return res.json({ selected: corpusId });
  });

  const requireCorpusOwnerToShare = requireCorpusRole(['owner'], corpusIdFromParams, {
    forbiddenError: 'Only owners can share corpora',
  });
  app.post('/api/corpora/:id/share', requireAuthMiddleware, requireCorpusOwnerToShare, (req, res) => {
    const corpusId = Number(req.params.id);
    const { username, role = 'viewer' } = req.body || {};
    const normalizedRole = String(role || 'viewer').trim().toLowerCase();
    if (!username) {
      return res.status(400).json({ error: 'Missing username' });
    }
    if (!['viewer', 'editor'].includes(normalizedRole)) {
      return res.status(400).json({ error: 'Role must be viewer or editor' });
    }
    const target = authDb.prepare('SELECT id FROM users WHERE username = ?').get(username);
    if (!target) {
      return res.status(404).json({ error: 'User not found' });
    }
    if (Number(target.id) === Number(req.user.id)) {
      return res.status(400).json({ error: 'Cannot change your own corpus role' });
    }
    authDb
      .prepare('INSERT OR REPLACE INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, ?)')
      .run(target.id, corpusId, normalizedRole);
    return res.json({ shared: true });
  });

  app.get('/api/corpora/:id/kantropos-assignment', requireAuthMiddleware, requireCorpusMember(corpusIdFromParams), (req, res) => {
    const corpusId = Number(req.params.id);
    return res.json({
      assignment: getCorpusKantroposAssignment(authDb, corpusId),
      corpora: KANTROPOS_TARGETS,
      root_path: KANTROPOS_CORPORA_ROOT,
      can_edit: isAdminUser(req.user, authConfig),
    });
  });

  // Only the admin assigns a Kantropos corpus (BE-19): an assignment grants the
  // corpus's owners and editors rights on the target (canUseKantroposTarget).
  // With no roles listed, only the corpus role 'admin' passes; a non-member
  // still gets 'No access to this corpus' first.
  const requireKantroposAssigner = requireCorpusRole([], corpusIdFromParams, {
    forbiddenError: 'Only the global admin can assign a Kantropos corpus',
  });
  app.put('/api/corpora/:id/kantropos-assignment', requireAuthMiddleware, requireKantroposAssigner, (req, res) => {
    const corpusId = Number(req.params.id);
    const nextTargetIdRaw = req.body?.targetId;
    const nextTargetId = nextTargetIdRaw === null || nextTargetIdRaw === undefined || nextTargetIdRaw === ''
      ? null
      : String(nextTargetIdRaw);

    if (!nextTargetId) {
      authDb.prepare('DELETE FROM corpus_kantropos_assignments WHERE corpus_id = ?').run(corpusId);
      return res.json({ saved: true, assignment: null });
    }

    const target = getKantroposTargetById(nextTargetId);
    if (!target) {
      return res.status(400).json({ error: 'Unknown Kantropos corpus target' });
    }

    authDb
      .prepare(
        `INSERT INTO corpus_kantropos_assignments (
           corpus_id, target_id, target_name, target_path, updated_by_user_id, created_at, updated_at
         ) VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
         ON CONFLICT(corpus_id) DO UPDATE SET
           target_id = excluded.target_id,
           target_name = excluded.target_name,
           target_path = excluded.target_path,
           updated_by_user_id = excluded.updated_by_user_id,
           updated_at = CURRENT_TIMESTAMP`
      )
      .run(corpusId, target.id, target.name, target.path, req.user.id);

    return res.json({
      saved: true,
      assignment: getCorpusKantroposAssignment(authDb, corpusId),
    });
  });

  const requireCorpusOwnerToDelete = requireCorpusRole(['owner'], corpusIdFromParams, {
    forbiddenError: 'Only owners can delete corpora',
  });
  app.delete('/api/corpora/:id', requireAuthMiddleware, (req, res, next) => {
    const corpusId = Number(req.params.id);
    if (!Number.isFinite(corpusId) || corpusId <= 0) {
      return res.status(400).json({ error: 'Invalid corpus id' });
    }
    return next();
  }, requireCorpusOwnerToDelete, (req, res) => {
    const corpusId = Number(req.params.id);

    const corpus = authDb
      .prepare('SELECT id, name FROM corpora WHERE id = ?')
      .get(corpusId);
    if (!corpus) {
      return res.status(404).json({ error: 'Corpus not found' });
    }

    try {
      const result = authDb.transaction(() => {
        const affectedUsers = authDb
          .prepare('SELECT DISTINCT user_id FROM user_corpora WHERE corpus_id = ?')
          .all(corpusId)
          .map((row) => Number(row.user_id))
          .filter((id) => Number.isFinite(id) && id > 0);

        if (tableExists(authDb, 'pipeline_jobs')) {
          authDb.prepare('DELETE FROM pipeline_jobs WHERE corpus_id = ?').run(corpusId);
        }
        if (tableExists(authDb, 'ingest_entries')) {
          authDb.prepare('DELETE FROM ingest_entries WHERE corpus_id = ?').run(corpusId);
        }
        if (tableExists(authDb, 'ingest_source_metadata')) {
          authDb.prepare('DELETE FROM ingest_source_metadata WHERE corpus_id = ?').run(corpusId);
        }
        if (tableExists(authDb, 'corpus_kantropos_assignments')) {
          authDb.prepare('DELETE FROM corpus_kantropos_assignments WHERE corpus_id = ?').run(corpusId);
        }
        if (tableExists(authDb, 'corpus_works')) {
          authDb.prepare('DELETE FROM corpus_works WHERE corpus_id = ?').run(corpusId);
        }
        // Everything else keyed by corpus_id. These were missed before, which
        // left seed state and search-run registrations pointing at a corpus
        // that no longer exists.
        for (const table of ['corpus_items', 'seed_sources_hidden', 'seed_candidates_dismissed', 'seed_candidates_in_corpus']) {
          if (tableExists(authDb, table)) {
            authDb.prepare(`DELETE FROM ${table} WHERE corpus_id = ?`).run(corpusId);
          }
        }
        // Search runs registered to this corpus go with it (a run belongs to
        // exactly one corpus). Runs that were never registered — everything
        // before registration existed, plus runs made without a corpus
        // context — are NOT touched: works still point at them via run_id
        // for the provenance label, and they are history, not garbage.
        if (tableExists(authDb, 'search_runs') && tableExists(authDb, 'search_run_corpora')) {
          // Keep any owned run that a work still points at (run_id, or an
          // origin_key of "search:<id>"): its results may have been promoted
          // into another corpus, whose provenance label would otherwise
          // degrade to "Search #<id>".
          const ownedRunIds = authDb
            .prepare(
              `SELECT src.search_run_id
               FROM search_run_corpora src
               WHERE src.corpus_id = ?
                 AND NOT EXISTS (
                   SELECT 1 FROM works w
                   WHERE w.run_id = src.search_run_id
                      OR w.origin_key = 'search:' || src.search_run_id
                 )`
            )
            .all(corpusId)
            .map((row) => Number(row.search_run_id))
            .filter((id) => Number.isFinite(id) && id > 0);
          if (ownedRunIds.length > 0) {
            const placeholders = ownedRunIds.map(() => '?').join(', ');
            if (tableExists(authDb, 'search_results')) {
              authDb.prepare(`DELETE FROM search_results WHERE search_run_id IN (${placeholders})`).run(...ownedRunIds);
            }
            authDb.prepare(`DELETE FROM search_runs WHERE id IN (${placeholders})`).run(...ownedRunIds);
          }
        }
        if (tableExists(authDb, 'search_run_corpora')) {
          authDb.prepare('DELETE FROM search_run_corpora WHERE corpus_id = ?').run(corpusId);
        }
        authDb.prepare('DELETE FROM user_corpora WHERE corpus_id = ?').run(corpusId);
        authDb.prepare('DELETE FROM corpora WHERE id = ?').run(corpusId);

        let fallbackCreated = 0;
        let requesterSelectedCorpusId = null;

        for (const userId of affectedUsers) {
          let nextCorpusId = authDb
            .prepare(
              `SELECT c.id
               FROM corpora c
               JOIN user_corpora uc ON uc.corpus_id = c.id
               WHERE uc.user_id = ?
               ORDER BY c.created_at DESC, c.id DESC
               LIMIT 1`
            )
            .get(userId)?.id;

          if (!nextCorpusId) {
            const created = authDb
              .prepare('INSERT INTO corpora (name, owner_user_id) VALUES (?, ?)')
              .run(defaultCorpusNameForUsername(authDb.prepare('SELECT username FROM users WHERE id = ?').get(userId)?.username), userId);
            nextCorpusId = created.lastInsertRowid;
            authDb
              .prepare("INSERT INTO user_corpora (user_id, corpus_id, role) VALUES (?, ?, 'owner')")
              .run(userId, nextCorpusId);
            fallbackCreated += 1;
          }

          authDb.prepare('UPDATE users SET last_corpus_id = ? WHERE id = ?').run(nextCorpusId, userId);
          if (userId === req.user.id) {
            requesterSelectedCorpusId = nextCorpusId;
          }
        }

        return {
          deleted: true,
          deleted_id: corpusId,
          deleted_name: corpus.name,
          selected_corpus_id: requesterSelectedCorpusId,
          affected_users: affectedUsers.length,
          fallback_corpora_created: fallbackCreated,
        };
      })();

      return res.json(result);
    } catch (error) {
      return sendServerError(req, res, '/api/corpora/:id DELETE', error, 'Failed to delete corpus');
    }
  });

  // Legacy `/api/bibliographies/*` endpoints were removed.
  // The app is DB-first; ingestion results are accessed via `/api/ingest/*`.

  // Configure multer for file upload
  const storage = multer.diskStorage({
    destination: function (req, file, cb) {
      cb(null, uploadDir);
    },
    filename: function (req, file, cb) {
      // Strip any directory components from the client-supplied name so a crafted
      // multipart filename (e.g. "../../etc/x") cannot escape uploadDir. Normalize
      // backslashes first so Windows-style separators are handled on POSIX too.
      // Decode first (FE-72), so the sanitization sees the real characters.
      const originalName = recoverUtf8Name(String(file.originalname || ''));
      const safeOriginalName = path.basename(originalName.replace(/\\/g, '/')) || 'upload';
      // A UUID makes the name unique by construction; staged_uploads, not the
      // name, binds the file to its uploader.
      cb(null, `${crypto.randomUUID()}-${clampUtf8Name(safeOriginalName, STAGED_NAME_MAX_BYTES)}`);
    }
  });

  const upload = multer({ storage: storage });

  // true when the caller may use this staged file: stub mode, the admin, or
  // the user who uploaded it. May throw; each caller runs it inside its try.
  const ownsStagedUpload = (req, filename) => {
    if (isStubMode() || isAdminUser(req.user, authConfig)) return true;
    return Boolean(
      authDb.prepare('SELECT 1 FROM staged_uploads WHERE filename = ? AND user_id = ?').get(filename, req.user?.id)
    );
  };

  // --- MODIFIED ENDPOINT: Upload PDF ---
  // Renamed conceptually, but keeping path for minimal frontend changes initially
  app.post('/api/process_pdf', requireAuthMiddleware, requireCorpusWriteAccess, upload.single('file'), (req, res) => { // Made non-async
    console.log('[/api/process_pdf -> /api/upload] Received upload request');
    try {
      console.log('[/api/upload] Inside TRY block.');
      if (!req.file) {
        console.log('[/api/upload] No file uploaded in request');
        return res.status(400).json({ error: 'No file uploaded' });
      }

      console.log('[/api/upload] req.file object:', JSON.stringify(req.file, null, 2));

      const storedFilename = req.file.filename; // Get filename generated by multer
      const filePath = req.file.path;
      console.log(`[/api/upload] File uploaded successfully: ${filePath}`);
      console.log(`[/api/upload] Stored filename: ${storedFilename}`);

      // A plain insert: a name collision fails rather than move ownership. On
      // failure the file stays where multer stored it.
      try {
        authDb.prepare('INSERT INTO staged_uploads (filename, user_id) VALUES (?, ?)').run(storedFilename, req.user.id);
      } catch (error) {
        return sendServerError(req, res, '/api/process_pdf', error, 'Server error during upload');
      }

      // Return the generated filename to the client
      console.log('[/api/upload] Attempting to send success response...');
      res.json({
        message: 'File uploaded successfully.',
        filename: storedFilename // Send back the name used on the server
      });
      console.log('[/api/upload] Success response sent.');

    } catch (error) {
      console.error('[/api/upload] CAUGHT ERROR in /api/process_pdf:', error);
      // Check if response has already been sent
      if (!res.headersSent) {
        const body = { error: 'Server error during upload' };
        if (isAdminUser(req.user, authConfig)) body.details = error?.message;
        res.status(500).json(body);
      } else {
        console.error('[/api/upload] Error occurred after headers sent.');
      }
      // Attempt to clean up file if upload failed mid-request?
      if (req.file && req.file.path) {
        fs.unlink(req.file.path, (unlinkErr) => {
          if (unlinkErr) console.error('[/api/upload] Error deleting partially uploaded file:', unlinkErr);
        });
      }
    }
  });
  // --- END MODIFIED UPLOAD ENDPOINT ---

  // --- NEW ENDPOINT: Extract Bibliography ---
  // Every reply of the extraction POST carries the process's boot id (FE-73,
  // spec D8), the middlewares' refusals included.
  const withBootId = (_req, res, next) => {
    const json = res.json.bind(res);
    res.json = (body) => json(
      body && typeof body === 'object' && !Array.isArray(body) && !('boot_id' in body) ? { ...body, boot_id: bootId } : body
    );
    next();
  };

  app.post('/api/extract-bibliography/:filename', withBootId, requireAuthMiddleware, bindSubmittedCorpus, requireCorpusWriteAccess, async (req, res) => {
    const { filename } = req.params;
    // Reject path separators (Express decodes %2F into the param) and confirm the
    // resolved path stays inside UPLOADS_DIR. ensureInsideDirectory is the real
    // traversal guard (it catches a bare ".."), so we don't reject every ".."
    // substring — that would 400 legitimate names like "paper..v2.pdf".
    const corpusId = req.corpusId;
    const corpusTag = String(corpusId || 'none');
    // An unscoped run (stub mode) keeps a null corpus on the wire.
    const eventCorpusId = corpusId === null || corpusId === undefined || !Number.isFinite(Number(corpusId)) ? null : Number(corpusId);
    // FE-73: an optional attempt id (omitted by old clients: no entry; any
    // other non-matching value, null included, is refused), then a retry's
    // expected boot id, both before any lookup or filesystem work.
    const { attemptId, expectedBootId } = req.body || {};
    if (attemptId !== undefined && (typeof attemptId !== 'string' || !EXTRACTION_ATTEMPT_ID_RE.test(attemptId))) {
      return res.status(400).json({ error: 'Invalid attemptId', boot_id: bootId });
    }
    if (expectedBootId !== undefined && expectedBootId !== bootId) {
      return res.status(412).json({ error: 'Server restarted', code: 'boot_changed', boot_id: bootId });
    }
    if (!filename || filename.includes('/') || filename.includes('\\')) {
      return res.status(400).json({ error: 'Invalid filename', boot_id: bootId });
    }
    const inputPdfPath = path.join(UPLOADS_DIR, filename);
    if (!ensureInsideDirectory(UPLOADS_DIR, inputPdfPath)) {
      return res.status(400).json({ error: 'Invalid filename', boot_id: bootId });
    }
    // 404, not 403: the answer does not confirm another user's file.
    try {
      if (!ownsStagedUpload(req, filename)) {
        console.warn('[/api/extract-bibliography] staged upload not owned:', req.user?.id, filename);
        return res.status(404).json({ error: EXTRACTION_UPLOAD_MISSING });
      }
    } catch (error) {
      return sendServerError(req, res, '/api/extract-bibliography', error, 'Failed to start bibliography extraction');
    }
    // A known attempt is never enqueued again: a replay answers its current
    // state before any new-run filesystem check (the upload or its pages may
    // be gone by now); the same id for another corpus or file is refused.
    const attemptMapKey = attemptId ? attemptKey(req.user, attemptId) : null;
    const known = attemptMapKey ? attempts.get(attemptMapKey) : null;
    if (known) {
      if (String(known.corpusId) !== String(corpusId) || known.filename !== filename) {
        return res.status(409).json({ error: 'attemptId already used', boot_id: bootId });
      }
      return res.status(202).json({ attempt_id: attemptId, state: known.state, boot_id: bootId });
    }
    const baseName = path.basename(filename, path.extname(filename)); // stable ingest_source

    // Each corpus extracts into its own page directory, and every artifact
    // path is checked before anything is read or enqueued (BE-60, spec D7).
    // The task below uses these checked paths and never rebuilds them.
    // get_bib_pages.py gets pagesDir itself: an --output-dir whose last
    // component equals the PDF's stem is written into directly, so producer
    // and route agree even for a stem equal to the corpus id.
    const outputDir = path.join(BIB_OUTPUT_DIR, 'corpora', corpusTag);
    const pagesDir = path.join(outputDir, baseName);
    // The legacy shared directory BIB_OUTPUT_DIR/<baseName> (reused when the
    // upload is gone) is validated here too, before any existence probe: a
    // missing one is simply no candidate, an existing one must pass the check.
    // As a real directory directly under the root, only the name 'corpora'
    // could reach another corpus's pages; that name is never legacy.
    // A stem of '.' or '..' would leave the root, so it is refused before any
    // filesystem probe.
    const legacyCandidate = path.join(BIB_OUTPUT_DIR, baseName);
    if (path.dirname(legacyCandidate) !== path.resolve(BIB_OUTPUT_DIR) && path.dirname(legacyCandidate) !== BIB_OUTPUT_DIR) {
      console.error(`[/api/extract-bibliography] Artifact path refused: ${legacyCandidate}`);
      return res.status(404).json({ error: EXTRACTION_UPLOAD_MISSING });
    }
    const legacyDir = baseName === 'corpora' ? null : legacyCandidate;
    let legacyPresent = false;
    if (legacyDir) {
      try {
        fs.lstatSync(legacyDir);
        legacyPresent = true;
      } catch (error) {
        if (error?.code !== 'ENOENT') {
          console.error(`[/api/extract-bibliography] lstat ${legacyDir} failed: ${error?.code ?? 'no code'} ${error?.message ?? error}`);
          legacyPresent = null;
        }
      }
    }
    if (
      !ensureCorporaDir() ||
      path.dirname(pagesDir) !== outputDir ||
      !checkArtifactPath(BIB_OUTPUT_DIR, outputDir) ||
      !checkArtifactPath(BIB_OUTPUT_DIR, pagesDir) ||
      legacyPresent === null ||
      (legacyPresent && !checkArtifactPath(BIB_OUTPUT_DIR, legacyDir))
    ) {
      console.error(`[/api/extract-bibliography] Artifact path refused: ${pagesDir}`);
      return res.status(404).json({ error: EXTRACTION_UPLOAD_MISSING });
    }

    console.log(`[/api/extract-bibliography] Received request for: ${filename}`);
    console.log(`[/api/extract-bibliography] Input PDF path: ${inputPdfPath}`);
    console.log(`[/api/extract-bibliography] Page output dir: ${outputDir}`);

    const inputExists = fs.existsSync(inputPdfPath);
    // With the upload gone, reuse extracted pages: the corpus's own first,
    // else the legacy directory. Another corpus's directory is never reused.
    let reuseDir = null;
    if (!inputExists) {
      const candidates = legacyPresent ? [pagesDir, legacyDir] : [pagesDir];
      reuseDir = candidates.find((dir) => hasScraperInputPdf(dir)) || null;
    }

    // 1. Check if we can proceed: either we have the uploaded PDF, or we can reuse extracted pages.
    if (!inputExists && !reuseDir) {
      console.error(`[/api/extract-bibliography] Input PDF not found: ${inputPdfPath}`);
      console.error(`[/api/extract-bibliography] No existing extracted pages found in: ${pagesDir} or the legacy directory`);
      return res.status(404).json({ error: EXTRACTION_UPLOAD_MISSING });
    }

    // Capacity check, insert and enqueue run in one synchronous step.
    let attempt = null;
    if (attemptMapKey) {
      evictExpiredAttempts();
      if (attempts.size >= attemptCap || userAttemptCount(req.user) >= attemptPerUser) {
        return res.status(429).json({ error: 'Too many extractions in progress', boot_id: bootId });
      }
      attempt = { corpusId, filename, state: 'queued', at: attemptNow(), endedAt: null };
      attempts.set(attemptMapKey, attempt);
    }
    // Attempt-bearing events go to the initiating user only.
    const eventTarget = attempt ? { userId: req.user?.id ?? null } : undefined;
    const attemptFields = attempt ? { attempt_id: attemptId } : {};

    const queueState = enqueueExtractionTask(corpusId, async () => {
      await new Promise((resolveTask) => {
        let settled = false;
        let sharedUploadedFileName = null;

        const finishTask = () => {
          if (settled) return;
          settled = true;
          resolveTask();
        };
        const sendExtractionStarted = () => {
          if (attempt) attempt.state = 'running';
          send(`[extract-status][corpus=${corpusTag}][base=${baseName}][file=${filename}] started`);
          sendEvent({
            kind: 'extraction',
            event: 'started',
            corpus_id: eventCorpusId,
            base_name: baseName,
            filename,
            ...attemptFields,
          }, eventTarget);
        };
        const sendExtractionSignal = ({ status = 'success', mode = '', reason = '' } = {}) => {
          const parts = [
            '[extract-status]',
            `[corpus=${corpusTag}]`,
            `[base=${baseName}]`,
            `[file=${filename}]`,
            'done',
            `status=${status}`,
          ];
          if (mode) parts.push(`mode=${mode}`);
          if (reason) parts.push(`reason=${reason}`);
          if (attempt) {
            attempt.state = status === 'success' ? 'success' : 'failed';
            attempt.endedAt = attemptNow();
          }
          send(parts.join(' '));
          sendEvent({
            kind: 'extraction',
            event: 'done',
            corpus_id: eventCorpusId,
            base_name: baseName,
            filename,
            status,
            mode: mode || null,
            reason: reason || null,
            ...attemptFields,
          }, eventTarget);
        };
        const cleanupSharedUpload = async () => {
          if (!sharedUploadedFileName) return;
          const toDelete = sharedUploadedFileName;
          sharedUploadedFileName = null;
          await llmDeleteUploaded(toDelete);
        };

        // Async so the page count and shared upload don't block the event loop;
        // the catch below still sees every setup error.
        void (async () => {
        try {
          sendExtractionStarted();
          // Read once, when this extraction starts (Admin setting > env > default).
          const inlineModels = extractionInlineModels();

          const inputPageCount = inputExists ? await getPdfPageCount(inputPdfPath) : null;
          if (inputPageCount) {
            console.log(`[/api/extract-bibliography] PDF page count: ${inputPageCount}`);
          }

          // For small PDFs, pre-upload once and reuse the same Gemini file in
          // get_bib_pages and inline fallback to avoid a second upload.
          if (inputExists && inputPageCount && inputPageCount <= 50) {
            try {
              sharedUploadedFileName = await llmUploadPdf(inputPdfPath);
              console.log(`[/api/extract-bibliography] Reusing uploaded Gemini file: ${sharedUploadedFileName}`);
              send(`[/api/extract-bibliography][corpus=${corpusTag}] Uploaded once for reuse: ${sharedUploadedFileName}`);
            } catch (uploadErr) {
              console.warn(`[/api/extract-bibliography] Shared upload failed, continuing without reuse: ${uploadErr?.message || uploadErr}`);
              send(`[/api/extract-bibliography][corpus=${corpusTag}] Shared upload unavailable; continuing with regular flow.`);
              sharedUploadedFileName = null;
            }
          }
          const runApiScraper = async ({
            inputDir = null,
            inputPdf = null,
            extractMode = 'page',
            chunkPages = 0,
            uploadedFileName = null,
            modelOverride = null,
            inlineModelOverride = null,
            extractModelOverride = null,
            label = 'APIscraper',
            model = null,
          }) => {
            // The label is one of SCOPED_LOG_LABELS (a fixed string); a model
            // goes after the corpus tag, so logLineCorpusId still classifies.
            const modelTag = model ? ` [model=${model}]` : '';
            const dbPath = DB_PATH;
            const scrapeApiArgs = ['--db-path', dbPath, '--ingest-source', baseName, '--extract-mode', extractMode];
            if (inputDir) scrapeApiArgs.push('--input-dir', inputDir);
            if (inputPdf) scrapeApiArgs.push('--input-pdf', inputPdf);
            if (chunkPages && Number(chunkPages) > 0) scrapeApiArgs.push('--chunk-pages', String(chunkPages));
            if (uploadedFileName) scrapeApiArgs.push('--uploaded-file-name', uploadedFileName);
            scrapeApiArgs.push('--seed-only');
            if (corpusId) scrapeApiArgs.push('--corpus-id', String(corpusId));

            console.log(`[/api/extract-bibliography] Spawning ${label}: python ${API_SCRAPER_SCRIPT} ${scrapeApiArgs.join(' ')}`);
            send(`[/api/extract-bibliography][corpus=${corpusTag}] Starting ${label}${model ? ` (${model})` : ''}...`);
            const { done } = spawnPython(API_SCRAPER_SCRIPT, scrapeApiArgs, {
              label,
              env: {
                ...(modelOverride ? { RAG_FEEDER_GEMINI_MODEL: modelOverride } : {}),
                ...(inlineModelOverride ? { RAG_FEEDER_API_INLINE_MODEL: inlineModelOverride } : {}),
                ...(extractModelOverride ? { RAG_FEEDER_API_EXTRACT_MODEL: extractModelOverride } : {}),
              },
              onStdoutLine: (line) => {
                console.log(`[${label} stdout]: ${line}`);
                send(`[${label}] [corpus=${corpusTag}]${modelTag} ${line}`);
              },
              onStderrLine: (line) => {
                console.error(`[${label} stderr]: ${line}`);
                send(`[${label} ERROR] [corpus=${corpusTag}]${modelTag} ${line}`);
              },
            });
            try {
              await done;
            } catch (error) {
              const code = error?.exitCode ?? error?.message ?? error;
              console.error(`[/api/extract-bibliography] ${label} exited with code ${code}`);
              send(`[/api/extract-bibliography][corpus=${corpusTag}] ${label} failed with code ${code}`);
              return false;
            }
            console.log(`[/api/extract-bibliography] Finished ${label}.`);
            return true;
          };

          // References this run produced are counted for its own corpus only,
          // so rows another corpus's run wrote never count as this run's
          // yield (BE-60). Every success path compares a count taken before
          // its scraper call with one taken after. A count that fails is
          // null, never zero: the run then cannot claim any yield and ends
          // failed with reason=count_error.
          const countIngestEntries = () => {
            try {
              if (!tableExists(authDb, 'ingest_entries')) return 0;
              return Number(
                authDb
                  .prepare('SELECT COUNT(*) AS c FROM ingest_entries WHERE ingest_source = ? AND corpus_id IS ?')
                  .get(baseName, corpusId ? Number(corpusId) : null)?.c || 0
              );
            } catch (error) {
              console.error(`[/api/extract-bibliography] Counting ingest entries failed for ${filename}:`, error);
              return null;
            }
          };
          // Rows added since `before`, or null when either count failed.
          const producedSince = (before) => {
            if (before === null) return null;
            const after = countIngestEntries();
            return after === null ? null : after - before;
          };

          // True once it has sent the terminal signal (success, or failed on a
          // count error); false leaves the failure signal to the caller.
          const runInlineFallback = async (reason) => {
            if (!inputExists) {
              console.error(`[/api/extract-bibliography] Cannot run inline fallback: input PDF missing (${inputPdfPath}).`);
              send(`[/api/extract-bibliography][corpus=${corpusTag}] Inline fallback skipped (input PDF missing).`);
              return false;
            }
            const chunkPages = inputPageCount && inputPageCount > 12 ? 10 : 0;
            const inlineUploadedFileName = chunkPages > 0 ? null : sharedUploadedFileName;
            const why = reason || 'reference page extraction returned no usable pages';
            console.warn(`[/api/extract-bibliography] Triggering inline citation fallback: ${why}`);
            send(
              `[/api/extract-bibliography][corpus=${corpusTag}] Triggering inline citation fallback (${why}, chunk_pages=${chunkPages || 0}).`
            );
            const beforeCount = countIngestEntries();
            if (beforeCount === null) {
              sendExtractionSignal({ status: 'failed', mode: 'inline', reason: 'count_error' });
              return true;
            }
            const ok = await runApiScraper({
              inputPdf: inputPdfPath,
              extractMode: 'inline',
              chunkPages,
              uploadedFileName: inlineUploadedFileName,
              inlineModelOverride: inlineModels.pro,
              label: 'APIscraper inline fallback',
            });
            if (!ok) return false;
            const produced = producedSince(beforeCount);
            if (produced === null) {
              sendExtractionSignal({ status: 'failed', mode: 'inline', reason: 'count_error' });
              return true;
            }
            if (produced <= 0) {
              send(`[/api/extract-bibliography][corpus=${corpusTag}] Inline fallback produced 0 references.`);
              return false;
            }
            sendExtractionSignal({ status: 'success', mode: 'inline', reason: why });
            return true;
          };

          // Fast-path: if the upload is missing but we already have extracted page PDFs, run the scraper only.
          if (reuseDir) {
            console.log(`[/api/extract-bibliography] Upload missing; reusing extracted pages in ${reuseDir}`);
            send(`[/api/extract-bibliography][corpus=${corpusTag}] Upload missing; reusing extracted pages in ${reuseDir}`);
            try {
              const sourceMetadataPath = path.join(reuseDir, 'source_metadata.json');
              if (!isRegularFile(sourceMetadataPath)) {
                send(`[/api/extract-bibliography][corpus=${corpusTag}] Source metadata sidecar not found after section extraction.`);
              } else {
                const parsed = JSON.parse(fs.readFileSync(sourceMetadataPath, 'utf8'));
                const sourceMetadata = normalizeIngestSourceMetadata(parsed?.source_metadata);
                if (sourceMetadata) {
                  const saved = upsertIngestSourceMetadata(authDb, {
                    corpusId,
                    ingestSource: baseName,
                    sourcePdf: null,
                    sourceMetadata,
                  });
                  if (saved) {
                    send(`[/api/extract-bibliography][corpus=${corpusTag}] Loaded source metadata from existing extraction.`);
                  }
                }
              }
            } catch (sourceMetaErr) {
              console.warn(`[/api/extract-bibliography] Failed to read source metadata sidecar from reused pages: ${sourceMetaErr?.message || sourceMetaErr}`);
              send(`[/api/extract-bibliography][corpus=${corpusTag}] Source metadata sidecar could not be loaded from reused pages.`);
            }
            const beforeCount = countIngestEntries();
            if (beforeCount === null) {
              sendExtractionSignal({ status: 'failed', mode: 'page_reuse', reason: 'count_error' });
              await cleanupSharedUpload();
              finishTask();
              return;
            }
            runApiScraper({
              inputDir: reuseDir,
              extractMode: 'page',
              label: 'APIscraper (reused pages)',
            })
              .then((ok) => {
                const produced = producedSince(beforeCount);
                if (produced === null) {
                  sendExtractionSignal({ status: 'failed', mode: 'page_reuse', reason: 'count_error' });
                } else if (produced <= 0) {
                  sendExtractionSignal({ status: 'failed', mode: 'page_reuse', reason: 'zero_yield' });
                } else if (!ok) {
                  sendExtractionSignal({ status: 'failed', mode: 'page_reuse' });
                } else {
                  sendExtractionSignal({ status: 'success', mode: 'page_reuse' });
                }
              })
              .catch((error) => {
                console.error(`[/api/extract-bibliography] Reused-page extraction failed for ${filename}:`, error);
                sendExtractionSignal({ status: 'failed', mode: 'page_reuse', reason: 'page_reuse_error' });
              })
              .finally(async () => {
                await cleanupSharedUpload();
                finishTask();
              });
            return;
          }

          // 3. Run get_bib_pages.py in background
          const getPagesArgs = [
            '--input-pdf', inputPdfPath,
            '--output-dir', pagesDir
          ];
          if (sharedUploadedFileName) {
            getPagesArgs.push('--uploaded-file-name', sharedUploadedFileName);
          }

          console.log(`[/api/extract-bibliography] Spawning: python ${GET_BIB_PAGES_SCRIPT} ${getPagesArgs.join(' ')}`);
          const { done: getPagesDone } = spawnPython(GET_BIB_PAGES_SCRIPT, getPagesArgs, {
            label: 'get_bib_pages',
            onStdoutLine: (line) => {
              console.log(`[get_bib_pages stdout]: ${line}`);
              send(`[get_bib_pages][corpus=${corpusTag}] ${line}`);
            },
            onStderrLine: (line) => {
              console.error(`[get_bib_pages stderr]: ${line}`);
              send(`[get_bib_pages ERROR][corpus=${corpusTag}] ${line}`);
            },
          });

          // Exit code 0 on success; on failure the runner's exitCode (-1 when the
          // process could not be spawned at all).
          getPagesDone.then(() => 0, (error) => error?.exitCode ?? -1).then((code) => {
            void (async () => {
              try {
                console.log(`[/api/extract-bibliography] ${GET_BIB_PAGES_SCRIPT} exited with code ${code}`);
                if (code !== 0) {
                  const errorMessage = `[/api/extract-bibliography] get_bib_pages.py exited with code ${code}.`;
                  send(`[/api/extract-bibliography][corpus=${corpusTag}] get_bib_pages.py exited with code ${code}.`);
                  console.error(errorMessage);
                  const ok = await runInlineFallback(`get_bib_pages failed with code ${code}`);
                  if (!ok) {
                    sendExtractionSignal({ status: 'failed', mode: 'inline', reason: `get_bib_pages_exit_${code}` });
                  }
                  return;
                }

                // get_bib_pages now writes source_metadata.json from the same Gemini call
                // that detects reference sections; ingest it before page/inline extraction.
                try {
                  const sourceMetadataPath = path.join(pagesDir, 'source_metadata.json');
                  if (isRegularFile(sourceMetadataPath)) {
                    const parsed = JSON.parse(fs.readFileSync(sourceMetadataPath, 'utf8'));
                    const sourceMetadata = normalizeIngestSourceMetadata(parsed?.source_metadata);
                    if (sourceMetadata) {
                      const saved = upsertIngestSourceMetadata(authDb, {
                        corpusId,
                        ingestSource: baseName,
                        sourcePdf: inputPdfPath,
                        sourceMetadata,
                      });
                      if (saved) {
                        send(`[/api/extract-bibliography][corpus=${corpusTag}] Source metadata extracted and saved.`);
                      }
                    } else {
                      send(`[/api/extract-bibliography][corpus=${corpusTag}] No source metadata inferred from section-detection call.`);
                    }
                  } else {
                    send(`[/api/extract-bibliography][corpus=${corpusTag}] Source metadata sidecar not found after section extraction.`);
                  }
                } catch (sourceMetaErr) {
                  console.warn(`[/api/extract-bibliography] Failed to read source metadata sidecar: ${sourceMetaErr?.message || sourceMetaErr}`);
                  send(`[/api/extract-bibliography][corpus=${corpusTag}] Source metadata sidecar could not be parsed.`);
                }

                // Proceed to page-level parsing when extracted pages exist; otherwise fallback to inline citation extraction.
                const jsonSubDir = pagesDir;
                const pageFiles = fs.existsSync(jsonSubDir)
                  ? fs.readdirSync(jsonSubDir).filter((file) => file.endsWith('.pdf'))
                  : [];

                if (pageFiles.length === 0) {
                  const errorMessage = `[/api/extract-bibliography] No extracted page PDFs found in: ${jsonSubDir}.`;
                  console.error(errorMessage);
                  send(`[/api/extract-bibliography][corpus=${corpusTag}] No extracted page PDFs found in: ${jsonSubDir}.`);
                  const ok = await runInlineFallback('no extracted bibliography pages found');
                  if (!ok) {
                    sendExtractionSignal({ status: 'failed', mode: 'inline', reason: 'no_extracted_pages' });
                  }
                  return;
                }

                // Measure references this run actually produced, so a page run
                // that "succeeds" (exit 0) but yields nothing escalates to a
                // stronger model instead of silently reporting success. Cheap by
                // default; escalate only when the cheap model returns nothing.
                const beforeCount = countIngestEntries();
                if (beforeCount === null) {
                  sendExtractionSignal({ status: 'failed', mode: 'page', reason: 'count_error' });
                  return;
                }
                const runPageMode = async (pageLabel, extractModelOverride = null) => {
                  await runApiScraper({
                    inputDir: jsonSubDir,
                    extractMode: 'page',
                    extractModelOverride,
                    label: pageLabel,
                  });
                  return producedSince(beforeCount);
                };
                // Inline mode re-reads the whole PDF with a citation-extraction
                // prompt. Switching MODE (not just bumping the model on the same
                // flaky page parse) is what recovers a page-mode miss, so a cheap
                // model in inline mode usually suffices; pro is only a last resort.
                const runInlineMode = async (inlineLabel, inlineModel) => {
                  if (!inputExists) return -1; // cannot inline without the source PDF
                  const chunkPages = inputPageCount && inputPageCount > 12 ? 10 : 0;
                  await runApiScraper({
                    inputPdf: inputPdfPath,
                    extractMode: 'inline',
                    chunkPages,
                    uploadedFileName: chunkPages > 0 ? null : sharedUploadedFileName,
                    inlineModelOverride: inlineModel,
                    label: inlineLabel,
                    model: inlineModel,
                  });
                  return producedSince(beforeCount);
                };

                // 1) cheap default page model (RAG_FEEDER_API_EXTRACT_MODEL)
                let produced = await runPageMode('APIscraper (page mode)');
                let producedMode = 'page';

                // 2) cheap INLINE on a 0-yield — the mode switch recovers flaky
                //    page-mode misses without paying for the pro model.
                if (produced !== null && produced <= 0) {
                  const cheapInline = inlineModels.cheap;
                  send(`[/api/extract-bibliography][corpus=${corpusTag}] Page mode produced 0 references; retrying with cheap inline (${cheapInline}).`);
                  produced = await runInlineMode('APIscraper inline', cheapInline);
                  producedMode = 'inline';
                }

                // 3) last resort: inline with the pro model (RAG_FEEDER_API_INLINE_MODEL)
                if (produced !== null && produced <= 0) {
                  const proInline = inlineModels.pro;
                  send(`[/api/extract-bibliography][corpus=${corpusTag}] Still 0 references; final fallback to inline (${proInline}).`);
                  produced = await runInlineMode('APIscraper inline', proInline);
                  producedMode = 'inline';
                }

                if (produced === null) {
                  sendExtractionSignal({ status: 'failed', mode: producedMode, reason: 'count_error' });
                  return;
                }
                if (produced <= 0) {
                  sendExtractionSignal({ status: 'failed', mode: producedMode, reason: 'zero_after_escalation' });
                  return;
                }

                console.log(`[/api/extract-bibliography] Bibliography extraction complete for ${filename} (${produced} reference(s) via ${producedMode}). Output in ${pagesDir}.`);
                send(`[/api/extract-bibliography][corpus=${corpusTag}] Bibliography extraction complete for ${filename} (${produced} reference(s)).`);
                sendExtractionSignal({ status: 'success', mode: producedMode });
              } catch (error) {
                console.error(`[/api/extract-bibliography] Unexpected post-processing error for ${filename}:`, error);
                sendExtractionSignal({ status: 'failed', reason: 'post_process_error' });
              } finally {
                await cleanupSharedUpload();
                finishTask();
              }
            })();
          });
        } catch (error) {
          console.error(`[/api/extract-bibliography] Error setting up processing for ${filename}:`, error);
          await cleanupSharedUpload();
          sendExtractionSignal({ status: 'failed', reason: 'setup_error' });
          finishTask();
        }
        })();
      });
    });

    // An attempt's reply is D8's: the task starts after it (its started
    // event says so). A request without an attempt id keeps today's reply.
    if (attempt) {
      res.status(202).json({ attempt_id: attemptId, state: 'queued', boot_id: bootId });
      return;
    }
    res.status(202).json({
      message: queueState.queued
        ? 'Bibliography extraction queued.'
        : inputExists
          ? 'Bibliography extraction process started.'
          : 'Bibliography parsing started (reusing previously extracted reference pages).',
      state: queueState.queued ? 'queued' : 'started',
      queued: queueState.queued,
      queue_position: queueState.queuePosition,
      boot_id: bootId,
    });
  });

  // The caller's own attempt only, and only while the caller can still read
  // its corpus; anything else is 'unknown' (FE-73, spec D8).
  app.get('/api/extract-bibliography/attempts/:attemptId', requireAuthMiddleware, (req, res) => {
    const entry = attempts.get(attemptKey(req.user, String(req.params.attemptId || '')));
    const readable = entry && (isStubMode() || resolveCorpusRole(authDb, req.user, entry.corpusId, authConfig));
    return res.json({ state: readable ? entry.state : 'unknown', boot_id: bootId });
  });
  // --- END NEW ENDPOINT ---

  // Legacy `/api/bibliographies/consolidate` endpoint removed (DB-first pipeline).

  app.post('/api/keyword-search/preview', requireAuthMiddleware, bindSubmittedCorpus, requireCorpusWriteAccess, async (req, res) => {
    const built = buildKeywordSearchArgs(req);
    if (built.error) return res.status(400).json({ error: built.error });
    const threshold = searchWarnThreshold();
    const creditsPerPage = searchCreditsPerPage(req.body?.query);
    if (isStubMode()) {
      return res.json({ count: STUB_RESULTS.keywordResults.length, threshold, creditsPerPage });
    }
    try {
      const payload = await runPythonJson(KEYWORD_SEARCH_SCRIPT, [...built.args, '--count-only'], { dbPath: DB_PATH, corpusId: req.corpusId });
      return res.json({
        // An unknown count stays null, never 0: the frontend then asks first (FE-55).
        count: Number.isInteger(payload?.count) && payload.count >= 0 ? payload.count : null,
        threshold,
        creditsPerPage: Number(payload?.credits_per_page) > 0 ? Number(payload.credits_per_page) : creditsPerPage,
      });
    } catch (error) {
      console.error('[/api/keyword-search/preview] Error:', error);
      const failure = keywordSearchErrorResponse(error);
      if (failure.status === 500) {
        return res.status(502).json({ error: serverErrorText(req, error, 'Keyword search failed') });
      }
      return res.status(failure.status).json({ error: failure.message });
    }
  });

  app.post('/api/keyword-search', requireAuthMiddleware, bindSubmittedCorpus, requireCorpusWriteAccess, (req, res) => {
    const built = buildKeywordSearchArgs(req);
    if (built.error) return res.status(400).json({ error: built.error });
    if (isStubMode()) {
      return res.json({
        runId: 0,
        results: STUB_RESULTS.keywordResults,
        source: 'stub',
        fetched_count: STUB_RESULTS.keywordResults.length,
        truncated_results: false,
      });
    }
    let responded = false;
    let createdRunId = null;
    const { child, done: spawned } = spawnPython(KEYWORD_SEARCH_SCRIPT, built.args, {
      dbPath: DB_PATH,
      corpusId: req.corpusId,
      onStdoutLine: (line) => {
        if (!line.startsWith('{')) return;
        let event;
        try { event = JSON.parse(line); } catch { return; }
        if (event?.event !== 'run_created' || responded) return;
        const runId = Number(event.runId);
        if (!Number.isFinite(runId) || runId <= 0) return;
        // Ownership registration is what makes the run visible and cancelable
        // (the seed list and the cancel route both go through
        // search_run_corpora). A run we cannot register would keep fetching
        // with nobody able to see or stop it, so kill it and fail the request
        // instead of answering 202 for a ghost.
        responded = true;
        // Set before the upsert: the row exists either way, so the settle hop
        // below must be able to close it out even on the failure path.
        createdRunId = runId;
        try {
          upsertSearchRunCorpus(authDb, { searchRunId: runId, corpusId: Number(req.corpusId) });
        } catch (error) {
          console.error('[/api/keyword-search] Failed to record run/corpus ownership:', error?.message || error);
          try { child.kill('SIGTERM'); } catch { /* already gone */ }
          res.status(500).json({ error: 'Could not register the search run' });
          return;
        }
        activeSearchRuns.set(runId, child);
        res.status(202).json({ runId, status: 'running' });
      },
    });
    // As before, a run that exits 0 without a JSON summary counts as failed.
    const done = spawned.then(({ stdout }) => parseJsonFromOutput(stdout));
    done
      .then(
        // The run row carries a quota stop to the UI (status 'done', error = the note).
        (payload) => { openAlexQuotaStop('/api/keyword-search', payload); return null; },
        (error) => {
          console.error('[/api/keyword-search] Search script failed:', error);
          if (!responded) {
            responded = true;
            const failure = keywordSearchErrorResponse(error);
            const message = failure.status === 500 ? serverErrorText(req, error, 'Keyword search failed') : failure.message;
            res.status(failure.status).json({ error: message });
          }
          return error;
        },
      )
      .then((error) => {
        for (const [runId, proc] of activeSearchRuns) if (proc === child) activeSearchRuns.delete(runId);
        if (!responded) { responded = true; res.status(500).json({ error: 'Search ended before creating a run' }); }
        // A child that dies without running its own handlers (SIGKILL, OOM,
        // a hard container stop) leaves the row 'running' forever and the UI
        // polling it forever. The process is gone here either way, so any row
        // still marked running is by definition dead.
        if (createdRunId !== null) {
          finalizeDeadSearchRun(authDb, createdRunId, error);
        }
      });
  });

  app.post('/api/keyword-search/:runId/cancel', requireAuthMiddleware, requireCorpusWriteAccess, (req, res) => {
    const runId = Number(req.params.runId);
    const child = activeSearchRuns.get(runId);
    if (!child) return res.status(404).json({ error: 'No running search with that id' });
    const owner = tableExists(authDb, 'search_run_corpora')
      ? authDb.prepare('SELECT corpus_id FROM search_run_corpora WHERE search_run_id = ?').get(runId)
      : null;
    if (!owner || Number(owner.corpus_id) !== Number(req.corpusId)) {
      return res.status(404).json({ error: 'No running search with that id' });
    }
    child.kill('SIGTERM');
    return res.json({ cancelled: true });
  });

  app.get('/api/seed/sources', requireAuthMiddleware, (req, res) => {
    try {
      const limit = Math.max(1, Math.min(500, coerceInt(req.query?.limit, 100) || 100));
      const q = String(req.query?.q || '').trim();
      // The list only renders counts and run progress; resolving every
      // candidate's state for every seed on every poll is what made this
      // route expensive. The candidates route computes state_counts for the
      // one seed the user expanded.
      const sources = listSeedSources(authDb, req.corpusId, {
        limit,
        resolveDownloadedFilePath: findDownloadedFilePath,
        q,
        withStateCounts: false,
        runErrorDetail: isAdminUser(req.user, authConfig),
      });
      return res.json({ source: 'db', sources, total: sources.length });
    } catch (error) {
      return sendServerError(req, res, '/api/seed/sources', error, 'Failed to load seed sources');
    }
  });

  // Serves the ORIGINAL uploaded seed PDF (spec line 20). Distinct from
  // .../candidates/:candidateKey/file, which serves a promoted corpus item.
  // Only seed-document sources have one; search runs have no single PDF.
  app.get('/api/seed/sources/pdf/:sourceKey/file', requireAuthMiddleware, (req, res) => {
    const sourceKey = String(req.params?.sourceKey || '').trim();
    if (!sourceKey) return res.status(400).json({ error: 'Invalid seed source' });
    try {
      const row = authDb
        .prepare('SELECT source_pdf FROM ingest_source_metadata WHERE corpus_id = ? AND ingest_source = ?')
        .get(req.corpusId, sourceKey);
      if (!row) {
        return res.status(404).json({ error: 'No original document stored for this seed' });
      }
      // Stored path first, then the upload named after the seed — see
      // resolveSeedDocumentPath for why both are tried.
      const resolved = resolveSeedDocumentPath({ sourcePdf: row.source_pdf, sourceKey, uploadsDir: UPLOADS_DIR });
      if (!resolved) {
        return res.status(404).json({ error: 'Original document is no longer available' });
      }
      return res.download(resolved, path.basename(resolved));
    } catch (error) {
      return sendServerError(req, res, '/api/seed/sources/pdf/:sourceKey/file', error, 'Failed to serve seed document');
    }
  });

  app.get('/api/seed/sources/:sourceType/:sourceKey/candidates', requireAuthMiddleware, (req, res) => {
    try {
      const sourceType = String(req.params?.sourceType || '').trim().toLowerCase();
      const sourceKey = String(req.params?.sourceKey || '').trim();
      if (!isSeedSourceType(sourceType) || !sourceKey) {
        return res.status(400).json({ error: 'Invalid seed source' });
      }
      // One resolver for both calls: building it is the expensive part. It
      // applies the file route's read rule (D2), so a match the caller cannot
      // read is not shown as downloaded.
      const isAdmin = isAdminUser(req.user, authConfig);
      const stateResolver = createStateResolver(authDb, req.corpusId, {
        resolveDownloadedFilePath: findDownloadedFilePath,
        canReadWork: isAdmin ? null : (id) => workReadableByUser(authDb, req.user, id, authConfig),
      });
      const q = String(req.query?.q || '').trim();
      const { limit, offset, sort, dir } = parseCandidatePaging(req.query);
      // Sorting by state is done in JS over the whole seed (SQL cannot see a
      // resolved state), so it has to materialize every candidate. The UI
      // hides the option above the limit; reject it here too so a crafted
      // request cannot make the backend resolve an unbounded seed.
      let total = null;
      if (SEED_STATE_SORTS.has(sort)) {
        total = countSeedCandidates(authDb, req.corpusId, sourceType, sourceKey, { q });
        const stateSortLimit = seedStateCountLimit();
        if (total > stateSortLimit) {
          return res.status(400).json({
            error: `Sorting by state needs every item resolved; not available above ${stateSortLimit.toLocaleString('en-US')} items`,
          });
        }
      }
      let candidates = listSeedCandidates(authDb, req.corpusId, sourceType, sourceKey, {
        stateResolver,
        resolveDownloadedFilePath: findDownloadedFilePath,
        q,
        limit,
        offset,
        sort,
        dir,
      });
      // The absolute server path is admin-only (as the logs' source_file).
      if (!isAdmin) candidates = candidates.map(({ downloaded_file_path: _path, ...rest }) => rest);
      if (total === null) total = countSeedCandidates(authDb, req.corpusId, sourceType, sourceKey, { q });
      // `summary=light` drops the summary's state counts, which cost a
      // full-seed state resolution. Background polls send it (they never read
      // them); the initial expand and user-driven reloads do not.
      const lightSummary = String(req.query?.summary || '').trim().toLowerCase() === 'light';
      const sourceSummary = listSeedSources(authDb, req.corpusId, {
        limit: 500,
        resolveDownloadedFilePath: findDownloadedFilePath,
        stateResolver,
        only: { sourceType, sourceKey },
        withStateCounts: !lightSummary,
        runErrorDetail: isAdminUser(req.user, authConfig),
        // Same filter as the candidate list, so candidate_count / state_counts
        // describe what is actually returned.
        q,
      }).find(
        (source) => source.source_type === sourceType && String(source.source_key) === sourceKey
      ) || null;
      return res.json({
        source: 'db',
        source_summary: sourceSummary,
        candidates,
        total,
        offset,
        limit,
      });
    } catch (error) {
      return sendServerError(req, res, '/api/seed/sources/:sourceType/:sourceKey/candidates', error, 'Failed to load seed candidates');
    }
  });

  app.get('/api/seed/sources/:sourceType/:sourceKey/candidates/:candidateKey/file', requireAuthMiddleware, (req, res) => {
    try {
      const sourceType = String(req.params?.sourceType || '').trim().toLowerCase();
      const sourceKey = String(req.params?.sourceKey || '').trim();
      const candidateKey = String(req.params?.candidateKey || '').trim();
      if (!isSeedSourceType(sourceType) || !sourceKey || !candidateKey) {
        return res.status(400).json({ error: 'Invalid seed candidate' });
      }

      // Only a work the caller may read is served; a match in another
      // corpus the caller cannot read is a 404.
      const workIds = findSeedCandidateDownloads(authDb, req.corpusId, sourceType, sourceKey, candidateKey,
        (id) => workReadableByUser(authDb, req.user, id, authConfig));
      if (workIds.length === 0) {
        return res.status(404).json({ error: 'Downloaded file not found for this seed candidate' });
      }

      // The read rule is checked again in the row query, so the file row and
      // its authorization come from one snapshot even if another writer
      // changes corpus membership in between (workReadableByUser's rule).
      // The first readable match whose file is on disk is served, the rule
      // the candidate list uses (D5).
      const isAdmin = isAdminUser(req.user, authConfig);
      let filePath = null;
      let sawRow = false;
      const fileRow = authDb.prepare(
        `SELECT w.id, w.title, w.file_path, w.origin_key
           FROM works w
          WHERE w.id = ?
            AND w.download_status = 'downloaded'
            ${isAdmin ? '' : `AND EXISTS (
              SELECT 1 FROM corpus_works cw
              JOIN user_corpora uc ON uc.corpus_id = cw.corpus_id
              WHERE cw.work_id = w.id AND uc.user_id = ?
            )`}
          LIMIT 1`
      );
      for (const workId of workIds) {
        const row = fileRow.get(...(isAdmin ? [workId] : [workId, req.user.id]));
        if (!row) continue;
        sawRow = true;
        filePath = findDownloadedFilePath(row.file_path, { originKey: row.origin_key });
        if (filePath) break;
      }

      if (!sawRow) {
        return res.status(404).json({ error: 'Downloaded file not found' });
      }
      if (!filePath) {
        return res.status(404).json({ error: 'Downloaded file is missing on disk' });
      }

      return res.download(filePath, path.basename(filePath));
    } catch (error) {
      return sendServerError(req, res, '/api/seed/sources/:sourceType/:sourceKey/candidates/:candidateKey/file', error, 'Failed to download seed candidate file');
    }
  });

  app.post('/api/seed/sources/:sourceType/:sourceKey/promote', requireAuthMiddleware, requireCorpusWriteAccess, async (req, res) => {
    const sourceType = String(req.params?.sourceType || '').trim().toLowerCase();
    const sourceKey = String(req.params?.sourceKey || '').trim();
    if (!isSeedSourceType(sourceType) || !sourceKey) {
      return res.status(400).json({ error: 'Invalid seed source' });
    }

    const rawCandidateKeys = Array.isArray(req.body?.candidateKeys) ? req.body.candidateKeys : [];
    const requestedCandidateKeys = [...new Set(rawCandidateKeys.map((value) => String(value || '').trim()).filter(Boolean))];
    const q = String(req.body?.q || '').trim();
    const workers = coerceInt(req.body?.workers, 6);
    const enqueueDownload = req.body?.enqueueDownload === undefined ? true : Boolean(req.body.enqueueDownload);
    const downloadBatchSize = coerceInt(req.body?.downloadBatchSize, 25);
    const expansion = buildUploadedDocsExpansion({
      relatedDepth: req.body?.relatedDepth,
      maxRelated: req.body?.maxRelated,
      includeDownstream: req.body?.includeDownstream,
      includeUpstream: req.body?.includeUpstream,
      relatedDepthDownstream: req.body?.relatedDepthDownstream,
      relatedDepthUpstream: req.body?.relatedDepthUpstream,
      relatedSort: req.body?.relatedSort,
      promotionMode: req.body?.promotionMode,
    });
    // Mode A (default): the selected items go to the corpus, but their expansion
    // lands in section 2 as new seeds for review rather than being pulled
    // straight in. Mode B keeps the historical download-everything path.
    const wantsExpansion = Boolean(
      (expansion.includeDownstream && expansion.relatedDepthDownstream >= 1) ||
      (expansion.includeUpstream && expansion.relatedDepthUpstream >= 1)
    );
    const expansionAsNewSeeds = expansion.promotionMode === 'new_seed' && wantsExpansion;
    // In new-seed mode the enrich job must not crawl — the expansion is handled
    // separately and reviewed before anything else enters the corpus.
    const enrichExpansion = expansionAsNewSeeds
      ? {
        ...expansion,
        includeDownstream: false,
        includeUpstream: false,
        relatedDepthDownstream: 0,
        relatedDepthUpstream: 0,
      }
      : expansion;
    if (workers === null || workers === undefined || !Number.isFinite(workers) || workers <= 0) {
      return res.status(400).json({ error: 'workers must be a positive number' });
    }
    if (enqueueDownload && (downloadBatchSize === null || downloadBatchSize === undefined || !Number.isFinite(downloadBatchSize) || downloadBatchSize <= 0)) {
      return res.status(400).json({ error: 'downloadBatchSize must be a positive number' });
    }

    try {
      const availableCandidates = listSeedCandidates(authDb, req.corpusId, sourceType, sourceKey, {
        stateResolver: null,
        resolveDownloadedFilePath: findDownloadedFilePath,
        q,
      });
      const promotableCandidates = availableCandidates.filter((candidate) => {
        const state = String(candidate?.state || '').trim().toLowerCase();
        return !Boolean(candidate?.in_corpus) && state !== 'downloaded';
      });
      const selectedCandidates = requestedCandidateKeys.length > 0
        ? promotableCandidates.filter((candidate) => requestedCandidateKeys.includes(String(candidate.candidate_key || '')))
        : promotableCandidates;
      const promotionCandidates = selectedCandidates.map((candidate) => ({
        candidate_key: candidate?.candidate_key || null,
        source_type: sourceType,
        source_key: sourceKey,
        title: candidate?.title || null,
        authors: candidate?.authors || [],
        year: candidate?.year || null,
        doi: candidate?.doi || null,
        openalex_id: candidate?.openalex_id || null,
        source: candidate?.source || null,
        publisher: candidate?.publisher || null,
        volume: candidate?.volume || null,
        issue: candidate?.issue || null,
        pages: candidate?.pages || null,
        url: candidate?.url || null,
        open_access_url: candidate?.open_access_url || null,
        type: candidate?.type || null,
        abstract: candidate?.abstract || null,
        keywords: candidate?.keywords || null,
        openalex_json: candidate?.openalex_json || null,
        metadata_source_type: candidate?.metadata_source_type || null,
        source_pdf: candidate?.source_pdf || null,
        ingest_source: candidate?.ingest_source || null,
        run_id: candidate?.run_id || null,
      }));

      if (promotionCandidates.length === 0) {
        return res.status(400).json({ error: 'No selectable seed candidates found for promotion' });
      }

      const promotionArgs = [
        '--db-path',
        DB_PATH,
      ];
      let tempCandidatesPath = null;
      const promotionCandidatesJson = JSON.stringify(promotionCandidates);
      if (promotionCandidatesJson.length > 100_000) {
        tempCandidatesPath = path.join(
          os.tmpdir(),
          `seed-promote-${req.corpusId}-${Date.now()}-${Math.random().toString(36).slice(2)}.json`
        );
        fs.writeFileSync(tempCandidatesPath, promotionCandidatesJson, 'utf8');
        promotionArgs.push('--candidates-file', tempCandidatesPath);
      } else {
        promotionArgs.push('--candidates-json', promotionCandidatesJson);
      }
      if (enqueueDownload) {
        promotionArgs.push('--enqueue-download');
      }

      let promotion;
      try {
        promotion = await runPythonJson(
          SEED_PROMOTE_SCRIPT,
          promotionArgs,
          { dbPath: DB_PATH, corpusId: req.corpusId }
        );
      } finally {
        if (tempCandidatesPath) {
          try {
            fs.unlinkSync(tempCandidatesPath);
          } catch (cleanupError) {
            console.warn('[/api/seed/sources/:sourceType/:sourceKey/promote] Failed to remove temp candidates file:', cleanupError);
          }
        }
      }

      const pendingWorkIds = [...new Set((promotion?.pending_work_ids || []).map((value) => Number(value)).filter((value) => Number.isFinite(value) && value > 0))];
      const shouldQueueEnrich = pendingWorkIds.length > 0;
      const shouldQueueDownload = Boolean(
        enqueueDownload && (
          shouldQueueEnrich ||
          Number(promotion?.queued_existing_download || 0) > 0 ||
          Number(promotion?.already_enriched || 0) > 0 ||
          Number(promotion?.already_queued_download || 0) > 0 ||
          Number(promotion?.queued_new_download || 0) > 0
        )
      );

      const jobs = [];
      let enrichJobId = null;
      let downloadJobId = null;
      if (shouldQueueEnrich) {
        enrichJobId = enqueuePipelineJob(req.corpusId, 'enrich', {
          limit: pendingWorkIds.length,
          workers,
          expansion: enrichExpansion,
          pending_work_ids: pendingWorkIds,
        });
        jobs.push({ id: enrichJobId, type: 'enrich' });
      }
      if (shouldQueueDownload) {
        downloadJobId = enqueuePipelineJob(req.corpusId, 'download', {
          batchSize: downloadBatchSize,
        }, { dedupeStatuses: ['pending', 'running'] });
        jobs.push({ id: downloadJobId, type: 'download' });
      }

      // Mode A: land the expansion as reviewable seeds in section 2. Failures
      // here must not undo a successful promotion, so they are reported
      // alongside the result rather than thrown.
      let expansionSeeds = [];
      let expansionError = null;
      let expansionWarning = null;
      let tempExpandSeedPath = null;
      if (expansionAsNewSeeds) {
        try {
          const expandSeedJson = JSON.stringify(promotionCandidates.map((candidate) => ({
            openalex_id: candidate.openalex_id,
            doi: candidate.doi,
            title: candidate.title,
          })));
          const expandArgs = [
            '--db-path', DB_PATH,
            '--max-related', String(expansion.maxRelated),
            '--related-sort', String(expansion.relatedSort || RELATED_SORT_DEFAULT),
          ];
          // Same ARG_MAX guard as the promotion call above: a big promotion's
          // seed list must not go through the command line.
          if (expandSeedJson.length > 100_000) {
            tempExpandSeedPath = path.join(
              os.tmpdir(),
              `seed-expand-${req.corpusId}-${Date.now()}-${Math.random().toString(36).slice(2)}.json`
            );
            fs.writeFileSync(tempExpandSeedPath, expandSeedJson, 'utf8');
            expandArgs.push('--seed-file', tempExpandSeedPath);
          } else {
            expandArgs.push('--seed-json', expandSeedJson);
          }
          if (expansion.includeDownstream && expansion.relatedDepthDownstream >= 1) {
            expandArgs.push('--include-downstream');
          }
          if (expansion.includeUpstream && expansion.relatedDepthUpstream >= 1) {
            expandArgs.push('--include-upstream');
          }
          const expandResult = await runPythonJson(SEED_EXPAND_SCRIPT, expandArgs, {
            dbPath: DB_PATH,
            corpusId: req.corpusId,
          });
          expansionWarning = openAlexQuotaStop('/api/seed/sources/:sourceType/:sourceKey/promote', expandResult);
          for (const run of expandResult?.runs || []) {
            const runId = Number(run?.run_id);
            if (!Number.isFinite(runId) || runId <= 0) continue;
            // Registering the run against this corpus is what makes it appear
            // as a seed in section 2.
            upsertSearchRunCorpus(authDb, { searchRunId: runId, corpusId: req.corpusId });
            expansionSeeds.push({
              run_id: runId,
              direction: run?.direction || '',
              label: run?.label || '',
              count: Number(run?.count || 0),
            });
          }
        } catch (error) {
          console.error('[/api/seed/sources/:sourceType/:sourceKey/promote] Expansion seeding failed:', error);
          expansionError = serverErrorText(req, error, 'Failed to build expansion seeds');
        } finally {
          if (tempExpandSeedPath) {
            try {
              fs.unlinkSync(tempExpandSeedPath);
            } catch (cleanupError) {
              console.warn('[/api/seed/sources/:sourceType/:sourceKey/promote] Failed to remove temp expansion seed file:', cleanupError);
            }
          }
        }
      }

      const expansionMessage = expansionAsNewSeeds
        ? expansionError
          ? ` Expansion seeds could not be built: ${expansionError}`
          : expansionSeeds.length > 0
            ? ` ${expansionSeeds.length} expansion seed(s) added to Seed for review.`
            : ' No related works were found to seed.'
        : '';
      const expansionNotice = expansionAsNewSeeds && !expansionError && expansionWarning ? ` ${expansionWarning}` : '';

      return res.json({
        success: true,
        request_id: '',
        jobs,
        tracking: null,
        enrich_job_id: enrichJobId,
        download_job_id: downloadJobId,
        promotion,
        promotion_mode: expansion.promotionMode,
        expansion_seeds: expansionSeeds,
        expansion_error: expansionError,
        expansion_warning: expansionWarning,
        backlog: readWorkerBacklogSummary(req.corpusId),
        message: (shouldQueueEnrich || shouldQueueDownload
          ? 'Selected candidates were added to the corpus pipeline. Background workers will continue from DB state.'
          : 'Selected candidates were already reflected in the corpus state.') + expansionMessage + expansionNotice,
      });
    } catch (error) {
      return sendServerError(req, res, '/api/seed/sources/:sourceType/:sourceKey/promote', error, 'Failed to promote seed candidates');
    }
  });

  app.post('/api/seed/candidates/dismiss', requireAuthMiddleware, requireCorpusWriteAccess, (req, res) => {
    try {
      const sourceType = String(req.body?.sourceType || '').trim().toLowerCase();
      const sourceKey = String(req.body?.sourceKey || '').trim();
      if (!isSeedSourceType(sourceType) || !sourceKey) {
        return res.status(400).json({ error: 'Invalid seed source' });
      }
      if (req.body?.all === true) {
        const q = String(req.body?.q || '').trim();
        const dismissed = dismissAllSeedCandidates(authDb, req.corpusId, sourceType, sourceKey, { q });
        return res.json({ success: true, dismissed });
      }
      const candidateKeys = Array.isArray(req.body?.candidateKeys) ? req.body.candidateKeys : [];
      if (candidateKeys.length === 0) {
        return res.status(400).json({ error: 'candidateKeys must be a non-empty array' });
      }
      const dismissed = dismissSeedCandidates(authDb, req.corpusId, sourceType, sourceKey, candidateKeys);
      return res.json({ success: true, dismissed });
    } catch (error) {
      return sendServerError(req, res, '/api/seed/candidates/dismiss', error, 'Failed to dismiss seed candidates');
    }
  });

  app.delete('/api/seed/sources/:sourceType/:sourceKey', requireAuthMiddleware, requireCorpusWriteAccess, (req, res) => {
    try {
      const sourceType = String(req.params?.sourceType || '').trim().toLowerCase();
      const sourceKey = String(req.params?.sourceKey || '').trim();
      if (!isSeedSourceType(sourceType) || !sourceKey) {
        return res.status(400).json({ error: 'Invalid seed source' });
      }
      const removed = hideSeedSource(authDb, req.corpusId, sourceType, sourceKey);
      return res.json({ success: true, removed });
    } catch (error) {
      return sendServerError(req, res, '/api/seed/sources/:sourceType/:sourceKey', error, 'Failed to remove seed source');
    }
  });

  app.get('/api/corpus', requireAuthMiddleware, requireCurrentCorpusMember, async (req, res) => {
    if (isStubMode()) return res.json(stubCorpusPage(req.query?.stage));
    const limit = Math.min(CORPUS_MAX_LIMIT, Math.max(0, coerceInt(req.query?.limit, 200)));
    const offset = coerceInt(req.query?.offset, 0);
    const query = String(req.query?.q || '').trim();
    const sort = String(req.query?.sort || '').trim();
    const stage = String(req.query?.stage || '');
    try {
      // SQL port of scripts/corpus_list.py (kept as the golden-test oracle).
      return res.json(listCorpus(authDb, { corpusId: req.corpusId ?? null, limit, offset, q: query, sort, stage }));
    } catch (error) {
      return sendServerError(req, res, '/api/corpus', error, 'Failed to fetch corpus');
    }
  });

  // Removal means unlinking from THIS corpus, never deleting the work or its
  // PDF: corpus_works is many-to-many, so the same work can belong to other
  // corpora, and the file still counts as reusable for future promotions.
  app.delete('/api/corpus/works/:workId', requireAuthMiddleware, requireCorpusWriteAccess, (req, res) => {
    const workId = coerceInt(req.params?.workId, null);
    if (!Number.isFinite(workId) || workId <= 0) {
      return res.status(400).json({ error: 'Invalid work id' });
    }
    try {
      // One transaction: a failed marker delete rolls the membership delete
      // back, so the work never leaves the corpus with its marker left behind.
      const removed = authDb.transaction(() => {
        const result = authDb
          .prepare('DELETE FROM corpus_works WHERE corpus_id = ? AND work_id = ?')
          .run(req.corpusId, workId);
        if (result.changes === 0) return 0;
        // Drop the explicit seed marker too, so the seed table stops showing the
        // item as promoted and offers it for promotion again.
        if (tableExists(authDb, 'seed_candidates_in_corpus')) {
          authDb
            .prepare('DELETE FROM seed_candidates_in_corpus WHERE corpus_id = ? AND work_id = ?')
            .run(req.corpusId, workId);
        }
        return result.changes;
      })();
      if (removed === 0) {
        return res.status(404).json({ error: 'Work is not a member of this corpus' });
      }
      return res.json({ removed: true, work_id: workId });
    } catch (error) {
      return sendServerError(req, res, '/api/corpus/works/:workId', error, 'Failed to remove work from corpus');
    }
  });

  // Bulk counterpart of DELETE /api/corpus/works/:workId. Transactional so a
  // partial removal cannot leave the table disagreeing with the DB, and ids not
  // in this corpus are reported rather than silently treated as removed.
  app.post('/api/corpus/works/remove', requireAuthMiddleware, requireCorpusWriteAccess, (req, res) => {
    const rawIds = Array.isArray(req.body?.workIds) ? req.body.workIds : [];
    const workIds = [...new Set(rawIds.map((value) => coerceInt(value, null)))]
      .filter((value) => Number.isFinite(value) && value > 0);
    if (workIds.length === 0) {
      return res.status(400).json({ error: 'workIds must be a non-empty array of positive ids' });
    }
    try {
      const unlink = authDb.prepare('DELETE FROM corpus_works WHERE corpus_id = ? AND work_id = ?');
      const clearMarker = tableExists(authDb, 'seed_candidates_in_corpus')
        ? authDb.prepare('DELETE FROM seed_candidates_in_corpus WHERE corpus_id = ? AND work_id = ?')
        : null;
      const apply = authDb.transaction((ids) => {
        const removedIds = [];
        for (const workId of ids) {
          const result = unlink.run(req.corpusId, workId);
          if (result.changes > 0) {
            removedIds.push(workId);
            // Let the seed table offer the item for promotion again.
            if (clearMarker) clearMarker.run(req.corpusId, workId);
          }
        }
        return removedIds;
      });
      const removedIds = apply(workIds);
      return res.json({
        removed: removedIds.length,
        removed_work_ids: removedIds,
        skipped_work_ids: workIds.filter((id) => !removedIds.includes(id)),
      });
    } catch (error) {
      return sendServerError(req, res, '/api/corpus/works/remove', error, 'Failed to remove works from corpus');
    }
  });

  app.post('/api/corpus/downloaded/:id/download-ticket', requireAuthMiddleware, (req, res) => {
    const itemId = coerceInt(req.params?.id, null);
    if (!Number.isFinite(itemId) || itemId <= 0) {
      return res.status(400).json({ error: 'Invalid downloaded item id' });
    }
    try {
      const row = authDb.prepare(
        `SELECT 1
           FROM works w
           JOIN corpus_works cw ON cw.work_id = w.id
          WHERE cw.corpus_id = ?
            AND w.id = ?
            AND w.download_status = 'downloaded'
          LIMIT 1`
      ).get(req.corpusId, itemId);
      if (!row) {
        return res.status(404).json({ error: 'Downloaded file not found in this corpus' });
      }
      const token = corpusDownloadTickets.mint({ userId: req.user.id, corpusId: req.corpusId, itemId });
      return res.json({
        url: `/api/corpus/downloaded/${encodeURIComponent(String(itemId))}/file?ticket=${encodeURIComponent(token)}`,
        expires_in_seconds: corpusDownloadTickets.ttlSeconds,
      });
    } catch (error) {
      return sendServerError(req, res, '/api/corpus/downloaded/:id/download-ticket', error, 'Failed to create download ticket');
    }
  });

  app.get('/api/corpus/downloaded/:id/file', requireCorpusDownloadAccess, async (req, res) => {
    const itemId = coerceInt(req.params?.id, null);
    if (!Number.isFinite(itemId) || itemId <= 0) {
      return res.status(400).json({ error: 'Invalid downloaded item id' });
    }
    try {
      const row = authDb.prepare(
        `SELECT w.id, w.title, w.file_path, w.origin_key
           FROM works w
           JOIN corpus_works cw ON cw.work_id = w.id
          WHERE cw.corpus_id = ?
            AND w.id = ?
            AND w.download_status = 'downloaded'
          LIMIT 1`
      ).get(req.corpusId, itemId);

      if (!row) {
        return res.status(404).json({ error: 'Downloaded file not found in this corpus' });
      }

      const filePath = resolveDownloadedFilePath(row.file_path, { originKey: row.origin_key });
      if (!filePath || !fs.existsSync(filePath)) {
        return res.status(404).json({ error: 'Downloaded file is missing on disk' });
      }

      const downloadName = path.basename(filePath);
      return res.download(filePath, downloadName);
    } catch (error) {
      return sendServerError(req, res, '/api/corpus/downloaded/:id/file', error, 'Failed to download corpus file');
    }
  });

  app.get('/api/openalex/quota', requireAuthMiddleware, (req, res) => {
    return res.json(readOpenAlexQuota());
  });

  // Type-ahead for the Topic field. OpenAlex autocomplete costs no credits,
  // so this can fire per keystroke (the UI debounces anyway). The key and
  // mailto go along so the request is attributed like every other one.
  app.get('/api/openalex/topics', requireAuthMiddleware, async (req, res) => {
    const q = String(req.query?.q || '').trim();
    if (!q) return res.status(400).json({ error: 'q is required' });
    const settings = appSettingsEnv();
    const params = new URLSearchParams({ q: q.slice(0, 200) });
    const apiKey = settings.OPENALEX_API_KEY || process.env.OPENALEX_API_KEY || process.env.RAG_FEEDER_OPENALEX_API_KEY;
    if (apiKey) params.set('api_key', apiKey);
    const mailto = process.env.OPENALEX_MAILTO || process.env.RAG_FEEDER_OPENALEX_MAILTO;
    if (mailto) params.set('mailto', mailto);
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 10_000);
      let upstream;
      try {
        upstream = await fetch(`https://api.openalex.org/autocomplete/topics?${params.toString()}`, {
          headers: { Accept: 'application/json' },
          signal: controller.signal,
        });
      } finally {
        clearTimeout(timer);
      }
      if (!upstream.ok) return res.status(502).json({ error: `OpenAlex answered ${upstream.status}` });
      return res.json({ topics: normalizeTopicSuggestions(await upstream.json()) });
    } catch (error) {
      return res.status(502).json({ error: error?.message || 'Topic lookup failed' });
    }
  });

  app.get('/api/recursion-config', requireAuthMiddleware, (req, res) => {
    res.json({
      keyword: RECURSION_DEFAULTS.keyword,
      uploadedDocs: RECURSION_DEFAULTS.uploadedDocs,
    });
  });

  app.get('/api/downloads', requireAuthMiddleware, requireCurrentCorpusMember, async (req, res) => {
    if (isStubMode()) {
      return res.json({ items: STUB_RESULTS.downloads, total: STUB_RESULTS.downloads.length, source: 'stub' });
    }
    const limit = coerceInt(req.query?.limit, 200);
    const offset = coerceInt(req.query?.offset, 0);
    try {
      return res.json(listDownloads(authDb, { corpusId: req.corpusId, limit, offset }));
    } catch (error) {
      return sendServerError(req, res, '/api/downloads', error, 'Failed to fetch download queue');
    }
  });

  app.get('/api/exports/:format', requireAuthMiddleware, requireCurrentCorpusMember, async (req, res) => {
    const rawFormat = String(req.params?.format || '').toLowerCase();
    const formatMap = { json: 'json', bibtex: 'bibtex', pdfs: 'pdfs_zip', bundle: 'bundle_zip' };
    const selectedFormat = formatMap[rawFormat];
    if (!selectedFormat) {
      return res.status(400).json({ error: 'format must be one of: json, bibtex, pdfs, bundle' });
    }

    const statusFilter = String(req.query?.status || '').trim().toLowerCase();
    const yearFrom = coerceInt(req.query?.year_from || req.query?.yearFrom, null);
    const yearTo = coerceInt(req.query?.year_to || req.query?.yearTo, null);
    const sourceFilter = String(req.query?.source || '').trim();

    if (yearFrom !== null && yearTo !== null && yearFrom > yearTo) {
      return res.status(400).json({ error: 'year_from must be <= year_to' });
    }

    if (isStubMode()) return sendStubExport(res, selectedFormat);

    const dbPath = DB_PATH;
    let exportDir = path.join(ARTIFACTS_DIR, 'exports');
    try {
      fs.mkdirSync(exportDir, { recursive: true });
      fs.accessSync(exportDir, fs.constants.W_OK);
    } catch (error) {
      exportDir = path.join('/tmp', 'rag-feeder-exports');
      fs.mkdirSync(exportDir, { recursive: true });
    }

    const args = ['--db-path', dbPath, '--output-dir', exportDir, '--format', selectedFormat];
    if (statusFilter) {
      args.push('--status', statusFilter);
    }
    if (yearFrom !== null) {
      args.push('--year-from', String(yearFrom));
    }
    if (yearTo !== null) {
      args.push('--year-to', String(yearTo));
    }
    if (sourceFilter) {
      args.push('--source', sourceFilter);
    }

    try {
      const payload = await runPythonJson(EXPORT_BUNDLE_SCRIPT, args, { dbPath, corpusId: req.corpusId });
      const outputPath = payload?.output_path ? path.resolve(String(payload.output_path)) : '';
      const safeRoot = path.resolve(exportDir) + path.sep;
      if (!outputPath || !outputPath.startsWith(safeRoot) || !fs.existsSync(outputPath)) {
        return res.status(500).json({ error: 'Export failed: output file missing' });
      }

      const downloadName = payload?.filename || path.basename(outputPath);
      return res.download(outputPath, downloadName);
    } catch (error) {
      return sendServerError(req, res, '/api/exports', error, 'Failed to export corpus data');
    }
  });
  app.get('/api/graph/3d/snapshot', requireAuthMiddleware, async (req, res) => {
    if (isStubMode()) {
      return res.json(stubGraph3dManifest());
    }

    const requested = buildGraph3dRequest(req);
    const corpusId = resolveGraph3dCorpusId(req, res, requested.corpusId);
    if (corpusId === undefined) return undefined;
    const options = { ...requested, corpusId };
    const key = graph3dSnapshotKey(options);
    const manifestPath = graph3dSnapshotPath(key, 'manifest.json');
    const refresh = req.query?.refresh === '1' || req.query?.refresh === 'true';

    try {
      if (!refresh && fs.existsSync(manifestPath)) {
        const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf-8'));
        // Serve cache immediately; if stale, rebuild in the background so the
        // next open is fresh without making this one wait.
        const ageMs = Date.now() - fs.statSync(manifestPath).mtimeMs;
        if (ageMs > GRAPH_3D_SNAPSHOT_TTL_MS) {
          buildGraph3dSnapshot(options, key).catch((err) =>
            console.warn('[graph3d] background rebuild failed:', err.message)
          );
        }
        return res.json({ ...decorateGraph3dManifest(manifest, key), source: 'snapshot-cache' });
      }

      const manifest = await buildGraph3dSnapshot(options, key);
      return res.json(decorateGraph3dManifest(manifest, key));
    } catch (error) {
      return sendServerError(req, res, '/api/graph/3d/snapshot', error, 'Failed to build 3D graph snapshot');
    }
  });

  app.get('/api/graph/3d/node/:nodeId', requireAuthMiddleware, async (req, res) => {
    const nodeId = String(req.params.nodeId || '').trim();
    if (!nodeId) {
      return res.status(400).json({ error: 'Missing node id' });
    }
    if (isStubMode()) {
      const node = stubGraphNode(nodeId);
      return node ? res.json(node) : res.status(404).json({ error: 'Node not found' });
    }

    try {
      const columns = new Set(listTableColumns(authDb, 'works'));
      const wanted = [
        'id',
        'title',
        'authors',
        'year',
        'doi',
        'openalex_id',
        'source',
        'publisher',
        'type',
        'abstract',
        'keywords',
        'metadata_status',
        'download_status',
        'origin_key',
        'source_pdf',
        'source_work_id',
        'relationship_type',
        'file_path',
      ].filter((column) => columns.has(column));
      if (!wanted.length) {
        return res.status(404).json({ error: 'Works table not found' });
      }
      const selectList = wanted.map((column) => `w.${column}`).join(', ');
      const row = findGraphNodeWork(authDb, nodeId, selectList, columns);
      // 404 rather than 403 so node ids do not reveal works in foreign corpora.
      if (!row || !workReadableByUser(authDb, req.user, row.id, authConfig)) {
        return res.status(404).json({ error: 'Node not found' });
      }
      return res.json({
        ...mapWorkRowToBrowserItem(row),
        publisher: row.publisher || '',
        abstract: row.abstract || '',
        keywords: row.keywords || '',
        source_pdf: row.source_pdf || '',
      });
    } catch (error) {
      return sendServerError(req, res, '/api/graph/3d/node/:nodeId', error, 'Failed to load node detail');
    }
  });

  app.get('/api/graph/3d/snapshot/:snapshotKey/:fileName', requireAuthMiddleware, requireGraph3dScopeAccess, async (req, res) => {
    const key = String(req.params.snapshotKey || '').trim();
    const fileName = String(req.params.fileName || '').trim();
    const allowedFiles = new Set(['manifest.json', 'nodes.bin', 'edges.bin', 'nodes_meta.json', 'clusters.json']);
    if (!/^[a-f0-9]{20}$/.test(key) || !allowedFiles.has(fileName)) {
      return res.status(400).json({ error: 'Invalid snapshot file request' });
    }
    // A versioned request names the build its manifest came from. After a
    // rebuild swapped the files, refuse it so the client reloads the manifest
    // instead of pairing files of two builds. The backend is the only writer
    // and swaps with sync renames, so nothing swaps between this check and the
    // next statement; sendFile's async open after it is an accepted residual.
    if (typeof req.query?.v === 'string') {
      let liveVersion;
      try {
        liveVersion = graph3dManifestVersion(key);
      } catch {
        res.set('Cache-Control', 'no-store');
        return res.status(500).json({ error: 'Could not read the graph snapshot manifest' });
      }
      if (liveVersion !== req.query.v) {
        res.set('Cache-Control', 'no-store');
        return res.status(409).json({ error: 'The graph snapshot was rebuilt; reload the graph.', code: 'snapshot_rebuilt' });
      }
    }
    const filePath = graph3dSnapshotPath(key, fileName);
    if (!fs.existsSync(filePath)) {
      return res.status(404).json({ error: 'Snapshot file not found' });
    }
    // Snapshot files are keyed by a content hash (params + cache version) and
    // the layout is seeded/reproducible, so a background rebuild barely moves
    // positions. Let the browser cache them so reopening the graph in a session
    // doesn't re-download several MB of nodes/edges every time.
    res.set('Cache-Control', 'private, max-age=600');
    const gzPath = `${filePath}.gz`;
    // Accept gzip unless the client explicitly refused it with q=0.
    const acceptEncoding = String(req.headers['accept-encoding'] || '');
    const acceptsGzip = /\bgzip\b/i.test(acceptEncoding)
      && !/\bgzip\s*;\s*q=0(\.0+)?(\s|,|$)/i.test(acceptEncoding);
    if (acceptsGzip && fs.existsSync(gzPath)) {
      // Serve the pre-gzipped copy (json or binary); the browser transparently
      // decodes it, so the frontend still receives the raw bytes. Stream it
      // rather than readFileSync-ing the whole (multi-MB) file into memory on
      // the event loop for every fetch.
      res.set('Content-Encoding', 'gzip');
      res.set('Content-Type', fileName.endsWith('.json')
        ? 'application/json; charset=utf-8'
        : 'application/octet-stream');
      res.set('Vary', 'Accept-Encoding');
      res.set('Content-Length', String(fs.statSync(gzPath).size));
      const stream = fs.createReadStream(gzPath);
      stream.on('error', (err) => {
        console.error('[/api/graph/3d/snapshot] stream error:', err.message);
        if (!res.headersSent) res.status(500).end();
        else res.destroy(err);
      });
      // If the client aborts mid-download, stop reading the file rather than
      // draining it to EOF (frees the fd and disk I/O on flaky connections).
      res.on('close', () => stream.destroy());
      return stream.pipe(res);
    }
    return res.sendFile(filePath);
  });

  app.post('/api/ingest/import-seed', requireAuthMiddleware, bindSubmittedCorpus, requireCorpusWriteAccess, async (req, res) => {
    const filename = String(req.body?.filename || '').trim();
    const kind = String(req.body?.kind || '').trim();
    if (!filename || !['bib', 'json'].includes(kind)) {
      return res.status(400).json({ error: 'filename and kind (bib|json) are required' });
    }
    if (filename.includes('/') || filename.includes('\\') || filename.includes('..')) {
      return res.status(400).json({ error: 'Invalid filename' });
    }
    const filePath = path.join(UPLOADS_DIR, filename);
    try {
      // 404, not 403: the answer does not confirm another user's file.
      const owned = ownsStagedUpload(req, filename);
      if (!owned) console.warn('[/api/ingest/import-seed] staged upload not owned:', req.user?.id, filename);
      if (!owned || !fs.existsSync(filePath)) {
        return res.status(404).json({ error: 'Uploaded file not found. Please re-upload.' });
      }
      // spawnPython appends the corpus flag from its corpusId option.
      const args = ['--db-path', DB_PATH, '--file', filePath, '--kind', kind, '--source-label', filename];
      const result = await runPythonJson(INGEST_IMPORT_SEED_SCRIPT, args, { dbPath: DB_PATH, corpusId: req.corpusId });
      if (result?.stopped) {
        // The summary goes to a session-local upload row; this is the lasting trace.
        console.error(
          `[/api/ingest/import-seed] stopped: ${filename} (corpus ${req.corpusId}): processed ${result.processed} of ${result.total}, `
            + `${result.added} added, ${result.corpus_linked} linked: ${result.error}`
        );
      }
      return res.json(result);
    } catch (error) {
      return sendServerError(req, res, '/api/ingest/import-seed', error, 'Failed to import seed file');
    }
  });

  app.post('/api/ingest/enqueue', requireAuthMiddleware, requireCorpusWriteAccess, async (req, res) => {
    const rawIds = req.body?.entryIds;
    if (!Array.isArray(rawIds) || rawIds.length === 0) {
      return res.status(400).json({ error: 'entryIds must be a non-empty array' });
    }
    const ids = [...new Set(rawIds.map((v) => Number(v)).filter((v) => Number.isFinite(v) && v > 0))];
    if (ids.length === 0) {
      return res.status(400).json({ error: 'No valid entry ids provided' });
    }

    const dbPath = DB_PATH;
    const args = ['--db-path', dbPath, '--entry-ids', ids.join(',')];
    try {
      const payload = await runPythonJson(INGEST_ENQUEUE_SCRIPT, args, { dbPath, corpusId: req.corpusId });
      return res.json(payload);
    } catch (error) {
      return sendServerError(req, res, '/api/ingest/enqueue', error, 'Failed to enqueue ingest entries');
    }
  });

  app.post('/api/ingest/process-marked', requireAuthMiddleware, requireCorpusWriteAccess, async (req, res) => {
    const limit = coerceInt(req.body?.limit, 10);
    const workers = coerceInt(req.body?.workers, 6);
    const enqueueDownload = Boolean(req.body?.enqueueDownload);
    const downloadBatchSize = coerceInt(req.body?.downloadBatchSize, 25);
    const expansion = buildUploadedDocsExpansion({
      relatedDepth: req.body?.relatedDepth,
      maxRelated: req.body?.maxRelated,
      includeDownstream: req.body?.includeDownstream,
      includeUpstream: req.body?.includeUpstream,
      relatedDepthDownstream: req.body?.relatedDepthDownstream,
      relatedDepthUpstream: req.body?.relatedDepthUpstream,
      relatedSort: req.body?.relatedSort,
      promotionMode: req.body?.promotionMode,
    });
    if (limit === null || limit === undefined || !Number.isFinite(limit) || limit <= 0) {
      return res.status(400).json({ error: 'limit must be a positive number' });
    }
    if (workers === null || workers === undefined || !Number.isFinite(workers) || workers <= 0) {
      return res.status(400).json({ error: 'workers must be a positive number' });
    }
    if (enqueueDownload && (downloadBatchSize === null || downloadBatchSize === undefined || !Number.isFinite(downloadBatchSize) || downloadBatchSize <= 0)) {
      return res.status(400).json({ error: 'downloadBatchSize must be a positive number' });
    }

    try {
      const markedRow = authDb
        .prepare(
          `SELECT COUNT(*) AS count
           FROM works w
           JOIN corpus_works cw ON cw.work_id = w.id
           WHERE cw.corpus_id = ?
             AND w.metadata_status IN ('pending', 'in_progress')
             AND w.download_status = 'not_requested'`
        )
        .get(req.corpusId);
      const marked = Number(markedRow?.count || 0);

      const jobs = [];
      let enrichJobId = null;
      let downloadJobId = null;
      if (marked > 0) {
        enrichJobId = enqueuePipelineJob(req.corpusId, 'enrich', {
          limit,
          workers,
          expansion,
        });
        jobs.push({ id: enrichJobId, type: 'enrich' });
      }
      if (enqueueDownload) {
        downloadJobId = enqueuePipelineJob(req.corpusId, 'download', {
          batchSize: downloadBatchSize,
        }, { dedupeStatuses: ['pending', 'running'] });
        jobs.push({ id: downloadJobId, type: 'download' });
      }

      return res.json({
        success: true,
        request_id: '',
        job_id: enrichJobId,
        enrich_job_id: enrichJobId,
        download_job_id: downloadJobId,
        jobs,
        tracking: null,
        marked,
        backlog: readWorkerBacklogSummary(req.corpusId),
        message: enqueueDownload
          ? 'Marked entries remain queued in the database. Background workers will enrich and download them automatically.'
          : 'Marked entries remain queued in the database. Background workers will enrich them automatically.'
      });
    } catch (error) {
      return sendServerError(req, res, '/api/ingest/process-marked', error, 'Failed to queue marked ingest entries for processing');
    }
  });

  app.get('/api/ingest/runs', requireAuthMiddleware, requireCurrentCorpusMember, async (req, res) => {
    const limit = coerceInt(req.query?.limit, 20);
    try {
      const { runs, total } = listIngestRuns(authDb, { corpusId: req.corpusId, limit });
      return res.json({ runs, total, source: 'db' });
    } catch (error) {
      return sendServerError(req, res, '/api/ingest/runs', error, 'Failed to fetch ingest runs');
    }
  });

  app.get('/api/ingest/stats', requireAuthMiddleware, requireCorpusMemberUnlessGlobal, async (req, res) => {
    const globalScope = String(req.query?.global || '').trim() === '1';
    if (globalScope && !isAdminUser(req.user, authConfig)) {
      return res.status(403).json({ error: 'Admin access required for global ingest stats' });
    }
    const corpusId = globalScope ? null : req.corpusId;
    try {
      return res.json({ stats: readIngestStats(authDb, corpusId ?? null), source: 'db' });
    } catch (error) {
      return sendServerError(req, res, '/api/ingest/stats', error, 'Failed to fetch ingest stats');
    }
  });

  app.get('/api/pipeline/daemon/status', requireAuthMiddleware, requireCorpusMemberUnlessGlobal, (req, res) => {
    try {
      const globalScope = String(req.query?.global || '').trim() === '1';
      if (globalScope && !isAdminUser(req.user, authConfig)) {
        return res.status(403).json({ error: 'Admin access required for global daemon status' });
      }
      return res.json({
        source: 'db',
        daemon: daemonStatusForRequest(req),
        backlog: readWorkerBacklogSummary(globalScope ? null : req.corpusId),
      });
    } catch (error) {
      return sendServerError(req, res, '/api/pipeline/daemon/status', error, 'Failed to fetch daemon status');
    }
  });

  app.get('/api/pipeline/jobs/summary', requireAuthMiddleware, requireCurrentCorpusMember, (req, res) => {
    try {
      if (!tableExists(authDb, 'pipeline_jobs')) {
        return res.json({
          source: 'db',
          counts: {
            pending: 0,
            running: 0,
            completed: 0,
            failed: 0,
            cancelled: 0,
            other: 0,
            total: 0,
          },
          jobs: [],
          daemon: daemonStatusForRequest(req),
        });
      }

      const rawJobIds = String(req.query?.job_ids ?? req.query?.jobIds ?? '').trim();
      const requestedJobIds = rawJobIds
        ? [...new Set(rawJobIds.split(',').map((part) => Number(part.trim())).filter((v) => Number.isFinite(v) && v > 0))]
        : [];
      const rawTypes = String(req.query?.types || '').trim().toLowerCase();
      const allowedTypes = new Set(['enrich', 'download', 'pipeline_tick', 'scrape_eurlex', 'scrape_expert_groups']);
      const requestedTypes = rawTypes
        ? [...new Set(rawTypes.split(',').map((part) => part.trim()).filter((value) => allowedTypes.has(value)))]
        : [];
      const recentLimit = Math.max(1, Math.min(500, coerceInt(req.query?.recent_limit ?? req.query?.recentLimit, 50) || 50));
      const limit = Math.max(recentLimit, requestedJobIds.length || 0);

      const whereClauses = ['corpus_id IS ?'];
      const params = [req.corpusId ?? null];
      if (requestedJobIds.length > 0) {
        whereClauses.push(`id IN (${requestedJobIds.map(() => '?').join(', ')})`);
        params.push(...requestedJobIds);
      }
      if (requestedTypes.length > 0) {
        whereClauses.push(`job_type IN (${requestedTypes.map(() => '?').join(', ')})`);
        params.push(...requestedTypes);
      }

      // Built from the requested ids and types: prepared per request, never cached (D4).
      const rows = authDb
        .prepare(
          `SELECT id, corpus_id, job_type, status, parameters_json, result_json, created_at, started_at, finished_at
           FROM pipeline_jobs
           WHERE ${whereClauses.join(' AND ')}
           ORDER BY created_at DESC, id DESC
           LIMIT ?`
        )
        .all(...params, limit);

      const counts = {
        pending: 0,
        running: 0,
        completed: 0,
        failed: 0,
        cancelled: 0,
        other: 0,
        total: rows.length,
      };

      const jobs = rows.map((row) => {
        const status = String(row.status || '').trim().toLowerCase();
        if (Object.prototype.hasOwnProperty.call(counts, status)) {
          counts[status] += 1;
        } else {
          counts.other += 1;
        }

        let paramsJson = null;
        let resultJson = null;
        try {
          paramsJson = row.parameters_json ? JSON.parse(row.parameters_json) : null;
        } catch (error) {
          paramsJson = null;
        }
        try {
          resultJson = row.result_json ? JSON.parse(row.result_json) : null;
        } catch (error) {
          resultJson = row.result_json || null;
        }
        const errorMessage =
          typeof resultJson === 'object' && resultJson !== null
            ? resultJson.error || null
            : typeof resultJson === 'string'
              ? resultJson
              : null;

        return {
          id: Number(row.id),
          corpus_id: row.corpus_id,
          job_type: row.job_type,
          status: row.status,
          request_id: paramsJson?.request_id || null,
          parameters: paramsJson,
          created_at: row.created_at,
          started_at: row.started_at,
          finished_at: row.finished_at,
          error: errorMessage,
          result: resultJson,
        };
      });

      return res.json({
        source: 'db',
        counts,
        filters: {
          corpus_id: req.corpusId ?? null,
          job_ids: requestedJobIds,
          types: requestedTypes,
          limit,
        },
        jobs,
        daemon: daemonStatusForRequest(req),
      });
    } catch (error) {
      return sendServerError(req, res, '/api/pipeline/jobs/summary', error, 'Failed to fetch job summary');
    }
  });

  const userCorpusIdsStmt = authDb.prepare('SELECT corpus_id FROM user_corpora WHERE user_id = ?');
  const userCorpusIds = (userId) => new Set(userCorpusIdsStmt.all(userId).map((row) => Number(row.corpus_id)));
  const sameIdSet = (a, b) => a.size === b.size && [...a].every((id) => b.has(id));

  app.get('/api/logs/tail', requireAuthMiddleware, async (req, res) => {
    // Server paths (source_file, error messages) are for the admin only.
    const detailed = isStubMode() || isAdminUser(req.user, authConfig);
    try {
      const type = String(req.query?.type || 'pipeline').trim().toLowerCase();
      const corpusIdRaw = req.query?.corpus_id ?? req.query?.corpusId;
      const hasCorpusId = corpusIdRaw !== undefined && corpusIdRaw !== null && String(corpusIdRaw).trim() !== '';
      const parsedCorpusId = hasCorpusId ? coerceInt(corpusIdRaw, null) : null;
      const lines = Math.min(2000, Math.max(1, coerceInt(req.query?.lines, 200) || 200));
      const cursor = Math.max(0, coerceInt(req.query?.cursor, 0) || 0);
      const includeRotatedRaw = String(req.query?.include_rotated ?? req.query?.includeRotated ?? '1').trim().toLowerCase();
      const includeRotated = !['0', 'false', 'no'].includes(includeRotatedRaw);
      const { logDir, maxFiles, appLogFile, pipelineLogFile, legacyPipelineLogFile } = getLogSettings();

      let sourceFile = null;
      if (type === 'pipeline') {
        sourceFile = pipelineLogFile;
      } else if (type === 'app') {
        sourceFile = appLogFile;
      } else {
        return res.status(400).json({ error: "Invalid log type. Use 'pipeline' or 'app'." });
      }

      // D11, in this order: app logs span every corpus and are admin only. A
      // given corpus_id is validated and membership-checked, then filtered on
      // that corpus's trusted tag. Only the exact scope=readable without a
      // corpus_id is the merged view: every line for the admin and in stub
      // mode (the only reads that continue into the old generation), the lines
      // tagged with one of a member's corpora otherwise. Anything else falls
      // back to the current corpus and reads the new generation only.
      const stub = isStubMode();
      const scope = String(req.query?.scope ?? '');
      let branch = 'all';
      let logCorpusId = Number.isFinite(parsedCorpusId) ? parsedCorpusId : null;
      let accept = () => true;
      let olderBase = null;
      let readable = null;
      let wasAdmin = false;
      if (type === 'app') {
        branch = 'app';
        if (!stub && !isAdminUser(req.user, authConfig)) {
          return res.status(403).json({ error: 'Admin access required' });
        }
      } else if (hasCorpusId || scope !== 'readable') {
        branch = 'corpus';
        if (!stub) {
          if (hasCorpusId && logCorpusId === null) {
            return res.status(400).json({ error: 'Invalid corpus_id' });
          }
          logCorpusId = logCorpusId ?? req.corpusId ?? null;
          if (!resolveRequestCorpusRole(req, res, () => logCorpusId)) return undefined;
        }
        // Stub mode without a (valid) corpus_id reads every line, as before.
        const wanted = logCorpusId;
        if (wanted !== null) accept = (line) => logLineCorpusId(line) === wanted;
      } else {
        branch = 'merged';
        wasAdmin = !stub && isAdminUser(req.user, authConfig);
        if (stub || wasAdmin) {
          olderBase = legacyPipelineLogFile;
        } else {
          readable = userCorpusIds(req.user.id);
          accept = (line) => readable.has(logLineCorpusId(line));
        }
      }

      if (!fs.existsSync(logDir)) {
        return res.json({
          type,
          entries: [],
          count: 0,
          lines,
          cursor,
          next_cursor: cursor,
          has_more: false,
          include_rotated: includeRotated,
          ...(detailed ? { source_file: sourceFile } : {}),
          source_exists: false,
        });
      }

      let window;
      try {
        window = await readLogWindow(sourceFile, { limit: lines, cursor, includeRotated, maxFiles, accept, olderBase });
      } catch (error) {
        if (error?.code === 'LOG_ROTATED') {
          console.warn('[logs/tail] window rotated twice', sourceFile);
          return res.status(503).json({ error: 'Log rotated during the read; retry' });
        }
        throw error;
      }

      // The read awaited: re-evaluate the branch the window was built with
      // against the user as it is now (D11).
      if (!stub) {
        const fresh = getUserById(authDb, req.user.id);
        let still = false;
        if (fresh) {
          if (branch === 'app') {
            still = isAdminUser(fresh, authConfig);
          } else if (branch === 'merged') {
            still = wasAdmin
              ? isAdminUser(fresh, authConfig)
              : !isAdminUser(fresh, authConfig) && sameIdSet(readable, userCorpusIds(fresh.id));
          } else {
            still = Boolean(resolveCorpusRole(authDb, fresh, logCorpusId, authConfig));
          }
        }
        if (!still) {
          return res.status(409).json({ error: 'Log access changed during the read' });
        }
      }

      return res.json({
        type,
        entries: window.entries,
        count: window.entries.length,
        lines,
        cursor: window.cursor,
        next_cursor: window.nextCursor,
        has_more: window.hasMore,
        include_rotated: includeRotated,
        ...(detailed ? { source_file: sourceFile } : {}),
        source_exists: fs.existsSync(sourceFile),
      });
    } catch (error) {
      console.error('[/api/logs/tail] Error:', error);
      if (!detailed) return res.status(500).json({ error: 'Could not read the log' });
      return res.status(500).json({ error: error?.message || 'Failed to tail logs' });
    }
  });

  // Enrich/download work runs in the Python daemon (pipeline_jobs); the app only
  // reports the daemon's heartbeat for that worker. Stub mode returns the fixed
  // snapshot the frontend expects without touching the daemon status file.
  function dbDrivenWorkerStatus(kind) {
    if (isStubMode()) {
      return kind === 'pipeline'
        ? {
          running: false,
          in_flight: false,
          started_at: null,
          last_tick_at: null,
          last_result: null,
          last_error: null,
          resolved_download_workers: 1,
          config: { intervalSeconds: 15, promoteBatchSize: 25, promoteWorkers: 6, downloadBatchSize: 5, downloadWorkers: 0 },
        }
        : { running: false, in_flight: false, last_result: null, last_error: null, config: { intervalSeconds: 60, batchSize: 3 } };
    }
    const workers = readPipelineDaemonStatus()?.workers || {};
    const worker = (kind === 'pipeline' ? workers.enrich : workers.download) || {};
    return {
      running: Boolean(worker.online),
      in_flight: String(worker.status || '').toLowerCase() === 'running',
      started_at: worker.last_seen_at || null,
      last_tick_at: worker.last_seen_at || null,
      last_result: worker.details || null,
      last_error: worker.status === 'error' ? JSON.stringify(worker.details || {}) : null,
      ...(kind === 'pipeline' ? { resolved_download_workers: Boolean((workers.download || {}).online) ? 1 : 0 } : {}),
      config: { mode: 'db-driven' },
    };
  }

  app.get('/api/pipeline/worker/status', requireAuthMiddleware, (req, res) => {
    if (isStubMode()) {
      return res.json(dbDrivenWorkerStatus('pipeline'));
    }
    if (!hasAdminWorkerAccess(req)) {
      return res.status(403).json({ error: 'Admin access required for diagnostics worker status' });
    }
    return res.json({ ...dbDrivenWorkerStatus('pipeline'), backlog: readWorkerBacklogSummary(req.corpusId) });
  });

  app.post('/api/pipeline/worker/start', requireAuthMiddleware, (req, res) => {
    if (!hasAdminWorkerAccess(req)) {
      return res.status(403).json({ error: 'Admin access required to manage pipeline workers' });
    }

    return res.json({
      running: true,
      in_flight: false,
      config: { mode: 'db-driven' },
      message: 'DB-driven enrich/download workers run continuously. Manual pipeline start is no longer used.',
    });
  });

  app.post('/api/pipeline/worker/pause', requireAuthMiddleware, (req, res) => {
    if (!hasAdminWorkerAccess(req)) {
      return res.status(403).json({ error: 'Admin access required to manage pipeline workers' });
    }

    return res.json({
      running: true,
      in_flight: false,
      force: Boolean(req.body?.force),
      message: 'DB-driven workers are managed outside the app. Manual pipeline pause is no longer used.',
    });
  });

  app.post('/api/pipeline/worker/pause-all', requireAuthMiddleware, (req, res) => {
    return res.status(404).json({ error: 'Not found' });
  });

  app.get('/api/downloads/worker/status', requireAuthMiddleware, (req, res) => {
    if (isStubMode()) {
      return res.json(dbDrivenWorkerStatus('download'));
    }
    if (!hasAdminWorkerAccess(req)) {
      return res.status(403).json({ error: 'Admin access required for diagnostics worker status' });
    }
    const backlog = readWorkerBacklogSummary(req.corpusId);
    return res.json({
      ...dbDrivenWorkerStatus('download'),
      queued_jobs: Number(backlog.queued_download || 0),
      running_jobs: Number(backlog.downloading || 0),
      queued_download_items: Number(backlog.queued_download || 0),
    });
  });

  app.post('/api/downloads/worker/start', requireAuthMiddleware, (req, res) => {
    if (!hasAdminWorkerAccess(req)) {
      return res.status(403).json({ error: 'Admin access required to manage download workers' });
    }
    const backlog = readWorkerBacklogSummary(req.corpusId);
    return res.json({
      running: true,
      queued_jobs: 0,
      queued_download_items: Number(backlog.queued_download || 0),
      outstanding_jobs_before: 0,
      desired_jobs: 0,
      per_job_max: 0,
      batch_size: 0,
      mode: 'db-driven',
      message: 'DB-driven download worker runs continuously. Manual start is no longer used.',
    });
  });

  app.post('/api/downloads/worker/stop', requireAuthMiddleware, (req, res) => {
    if (!hasAdminWorkerAccess(req)) {
      return res.status(403).json({ error: 'Admin access required to manage download workers' });
    }
    return res.json({
      running: true,
      cancelled_jobs: { pending: 0, running: 0 },
      message: 'DB-driven download worker is managed outside the app. Manual stop is no longer used.',
    });
  });

  app.post('/api/downloads/worker/run-once', requireAuthMiddleware, async (req, res) => {
    if (!hasAdminWorkerAccess(req)) {
      return res.status(403).json({ error: 'Admin access required to manage download workers' });
    }
    const backlog = readWorkerBacklogSummary(req.corpusId);
    return res.json({
      success: true,
      job_id: null,
      batch_size: 0,
      mode: 'db-driven',
      queued_download_items: Number(backlog.queued_download || 0),
      message: 'DB-driven download worker runs continuously. Run once is no longer used.',
    });
  });

  if (process.env.NODE_ENV !== 'test') {
    console.log('[pipeline-worker] DB-driven enrich/download workers expected; no pipeline_jobs scheduler started.');
  }

  // BE-59: the last error handler, after every route (createFinalErrorHandler).
  app.use(createFinalErrorHandler({ sendServerError }));

  app.warmGraph3dSnapshot = warmGraph3dSnapshot;
  // index.js hands these to attachLogSocket (logSocket.js) after listen().
  app.authDb = authDb;
  app.authConfig = authConfig;

  return app;
}
