// Schema probes and JSON parsing shared by the backend read paths. Probe
// results are never cached (scripts add columns and tables at run time); only
// the prepared statements are.

// One prepared statement per connection and SQL text, for the statements that
// run on every request or poll (D4). Only fixed SQL goes through it: a literal
// with ? parameters, or one of a few schema/scope variants. SQL built from
// request values (an IN list per id count) stays inline, so the cache holds a
// small fixed set. SQLite recompiles a cached statement after a schema change.
// Callers use .get/.all/.run only, never .iterate, .pluck or .raw.
const statementCache = new WeakMap()

export function cachedStatement(db, sql) {
  let perDb = statementCache.get(db)
  if (!perDb) {
    perDb = new Map()
    statementCache.set(db, perDb)
  }
  let statement = perDb.get(sql)
  if (!statement) {
    statement = db.prepare(sql)
    perDb.set(sql, statement)
  }
  return statement
}

// Test hook: how many statements are cached for this connection.
export function cachedStatementCount(db) {
  return statementCache.get(db)?.size ?? 0
}

export function tableExists(db, name) {
  return Boolean(cachedStatement(db, "SELECT name FROM sqlite_master WHERE type='table' AND name = ?").get(name))
}

export function listTableColumns(db, table) {
  if (!tableExists(db, table)) return []
  return db.prepare(`PRAGMA table_info(${table})`).all().map((row) => String(row.name || ''))
}

// The table-valued pragma takes the table as a parameter, so one statement
// serves every table (the backlog counts probe it on each recompute).
export function tableHasColumn(db, table, column) {
  return Boolean(cachedStatement(db, 'SELECT 1 FROM pragma_table_info(?) WHERE name = ?').get(table, column))
}

// '' / null / undefined give the fallback; an object passes through; a parse
// failure gives the fallback. A JSON 'null' parses to null.
export function parseJson(value, fallback = null) {
  if (value === undefined || value === null || value === '') return fallback
  if (typeof value === 'object') return value
  try {
    return JSON.parse(value)
  } catch {
    return fallback
  }
}
