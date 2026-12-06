import Database from 'better-sqlite3'
import { cachedStatement, tableExists, tableHasColumn, listTableColumns, parseJson } from '../src/dbHelpers.js'

let db
beforeEach(() => {
  db = new Database(':memory:')
})
afterEach(() => {
  db.close()
})

test('tableExists follows the schema', () => {
  expect(tableExists(db, 't')).toBe(false)
  db.exec('CREATE TABLE t (a)')
  expect(tableExists(db, 't')).toBe(true)
  db.exec('DROP TABLE t')
  expect(tableExists(db, 't')).toBe(false)
})

test('listTableColumns of a missing table is empty', () => {
  expect(listTableColumns(db, 't')).toEqual([])
  db.exec('CREATE TABLE t (a)')
  expect(listTableColumns(db, 't')).toEqual(['a'])
})

test('tableHasColumn sees a column added later', () => {
  db.exec('CREATE TABLE t (a)')
  expect(tableHasColumn(db, 't', 'b')).toBe(false)
  db.exec('ALTER TABLE t ADD COLUMN b')
  expect(tableHasColumn(db, 't', 'b')).toBe(true)
})

test('cachedStatement returns one statement per db and SQL text', () => {
  const sql = 'SELECT ? AS v'
  const first = cachedStatement(db, sql)
  expect(cachedStatement(db, sql)).toBe(first)
  expect(cachedStatement(db, 'SELECT ? AS w')).not.toBe(first)
  const other = new Database(':memory:')
  try {
    const otherStmt = cachedStatement(other, sql)
    expect(otherStmt).not.toBe(first)
    expect(cachedStatement(other, sql)).toBe(otherStmt)
    expect(first.get(1)).toEqual({ v: 1 })
    expect(otherStmt.get(2)).toEqual({ v: 2 })
  } finally {
    other.close()
  }
})

test('a cached statement follows a schema change', () => {
  db.exec('CREATE TABLE t (a)')
  db.exec('INSERT INTO t VALUES (1)')
  const stmt = cachedStatement(db, 'SELECT * FROM t')
  expect(stmt.all()).toEqual([{ a: 1 }])
  db.exec('ALTER TABLE t ADD COLUMN b')
  expect(cachedStatement(db, 'SELECT * FROM t').all()).toEqual([{ a: 1, b: null }])
})

test('parseJson keeps seed.js rule', () => {
  const fb = { fallback: true }
  expect(parseJson(null, fb)).toBe(fb)
  expect(parseJson(undefined, fb)).toBe(fb)
  expect(parseJson('', fb)).toBe(fb)
  expect(parseJson('{"a":1}', fb)).toEqual({ a: 1 })
  expect(parseJson('null', fb)).toBeNull()
  expect(parseJson('{bad', fb)).toBe(fb)
  const obj = { x: 1 }
  expect(parseJson(obj, fb)).toBe(obj)
  expect(parseJson('{bad')).toBeNull()
})
