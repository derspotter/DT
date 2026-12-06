import { WebSocketServer } from 'ws';
import jwt from 'jsonwebtoken';
import { escapeLogLineBreaks, getUserById, isAdminUser, logLineCorpusId } from './app.js';

function eventCorpusId(payload) {
  const id = payload?.corpus_id;
  return typeof id === 'number' && Number.isFinite(id) ? id : null;
}

function tokenFromRequest(req) {
  return String(req.headers['sec-websocket-protocol'] || '')
    .split(',')
    .map((entry) => entry.trim())
    .find((entry) => entry && entry !== 'bearer') || null;
}

export function attachLogSocket(
  server,
  {
    authDb,
    authConfig,
    path = '/api/ws',
    isStub = () => process.env.RAG_FEEDER_STUB === '1',
    appendLogLine = () => {},
    membershipTtlMs = 5000,
  } = {}
) {
  const clients = new Set();
  const corpusStmt = authDb
    ? authDb.prepare('SELECT corpus_id FROM user_corpora WHERE user_id = ?')
    : null;

  // Re-read the user's admin flag and memberships. A user that no longer
  // exists (or any lookup error) leaves the record with nothing visible.
  function loadAccess(record) {
    record.loadedAt = Date.now();
    try {
      const user = getUserById(authDb, record.userId);
      record.isAdmin = Boolean(user) && isAdminUser(user, authConfig);
      record.corpusIds = user
        ? new Set(corpusStmt.all(record.userId).map((row) => Number(row.corpus_id)))
        : new Set();
      return Boolean(user);
    } catch (error) {
      console.warn('[log-socket] Access lookup failed:', error?.message || error);
      record.isAdmin = false;
      record.corpusIds = new Set();
      return false;
    }
  }

  function canReceive(record, corpusId) {
    if (record.stub) return true;
    if (Date.now() - record.loadedAt > membershipTtlMs) loadAccess(record);
    if (record.isAdmin) return true;
    return corpusId !== null && record.corpusIds.has(corpusId);
  }

  // `userId`, when given, narrows delivery to that user's sockets (still
  // subject to canReceive); stub sockets have no user and keep receiving.
  function deliver(text, corpusId, userId = null) {
    clients.forEach((record) => {
      if (record.ws.readyState !== record.ws.OPEN) return;
      if (userId !== null && !record.stub && String(record.userId) !== String(userId)) return;
      if (canReceive(record, corpusId)) record.ws.send(text);
    });
  }

  const wss = new WebSocketServer({
    server,
    path,
    // Always complete the upgrade (the deploy probe expects a bare 101);
    // auth failures are reported with close code 4401 afterwards.
    handleProtocols: (protocols) => (protocols.has('bearer') ? 'bearer' : false),
  });

  wss.on('connection', (ws, req) => {
    const record = { ws, userId: null, isAdmin: false, corpusIds: new Set(), loadedAt: 0 };
    // Listeners first: a rejected peer can still send (malformed) frames while
    // the 4401 close handshake runs, and an unhandled 'error' would crash.
    ws.on('close', () => clients.delete(record));
    ws.on('error', (error) => {
      console.error('WebSocket error:', error);
      clients.delete(record);
    });

    if (isStub()) {
      record.isAdmin = true;
      record.stub = true;
      record.loadedAt = Date.now();
    } else {
      const token = tokenFromRequest(req);
      try {
        record.userId = token ? jwt.verify(token, authConfig.jwtSecret)?.sub ?? null : null;
      } catch {
        record.userId = null;
      }
      if (record.userId === null || !loadAccess(record)) {
        ws.close(4401, 'unauthorized');
        return;
      }
    }
    clients.add(record);
  });

  return {
    clients,
    broadcast(message) {
      // One record per line; classified once, by its header, as the tail does.
      const formatted = `[${new Date().toISOString()}] ${escapeLogLineBreaks(message)}`;
      appendLogLine(formatted);
      deliver(formatted, logLineCorpusId(formatted));
    },
    // An extraction attempt's events go to the initiating user only
    // (`target.userId`, FE-73); a user id is never part of a frame.
    broadcastEvent(payload, target) {
      if (!payload || typeof payload !== 'object') return;
      const { user_id: _userId, ...frame } = payload;
      deliver(JSON.stringify(frame), eventCorpusId(payload), target?.userId ?? null);
    },
    close() {
      clients.forEach((record) => record.ws.terminate());
      clients.clear();
      wss.close();
    },
  };
}
