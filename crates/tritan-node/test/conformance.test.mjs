// The Node runner of the shared conformance suite (conformance/ at the repository root). The
// Rust and Python runners take the same cases and must give the same results. The cases go
// through the public JavaScript API, query builder included.
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
const tritan = await import(process.env.TRITAN_NODE_PACKAGE ?? '../index.mjs')

const here = dirname(fileURLToPath(import.meta.url))
const CASES = process.env.TRITAN_CONFORMANCE ?? join(here, '..', '..', '..', 'conformance', 'cases')

const ERRORS = {
  TRITAN_INVALID: 'InvalidError',
  TRITAN_SQL: 'SqlError',
  TRITAN_CORRUPT: 'CorruptError',
  TRITAN_IO: 'IoError',
  TRITAN_POISONED: 'PoisonedError',
  TRITAN_LOCKED: 'LockedError',
}

const SPECIAL = { NaN: NaN, Infinity: Infinity, '-Infinity': -Infinity }

// Integers become bigints (i64) and other numbers stay numbers (f64), as the format says.
function parse(text) {
  return JSON.parse(text, (_key, value, context) =>
    typeof value === 'number' && !/[.eE]/.test(context.source) ? BigInt(context.source) : value,
  )
}

/** A value as the cases write it: {"f64": ...} for floats JSON cannot spell. */
function value(v) {
  if (v !== null && typeof v === 'object' && !Array.isArray(v) && 'f64' in v) {
    const x = v.f64
    return typeof x === 'string' ? SPECIAL[x] : Number(x)
  }
  return v
}

const AGG = { time_weighted_avg: tritan.timeWeightedAvg }
const agg = ([fn, field]) => (AGG[fn] ?? tritan[fn])(field)

function build(spec) {
  let q = tritan.Query.table(spec.table)
  for (const [method, ...args] of spec.steps ?? []) {
    switch (method) {
      case 'where': q = q.where(args[0]); break
      case 'where_not': q = q.whereNot(args[0]); break
      case 'filter': q = q.filter(args[0], args[1], value(args[2])); break
      case 'time': q = q.time(args[0] ?? null, args[1] ?? null); break
      case 'fields': q = q.fields(...args); break
      case 'aggregate': q = q.aggregate(...args.map(agg)); break
      case 'bucket': q = q.bucket(args[0], ...args.slice(1).map(agg)); break
      case 'group_by': q = q.groupBy(...args); break
      case 'fill': q = q.fill(args[0]); break
      case 'sma': q = q.sma(args[0], args[1]); break
      case 'ema': q = q.ema(args[0], args[1]); break
      default: throw new Error(`unknown step ${method}`)
    }
  }
  return q
}

async function setup(db, op) {
  switch (op.op) {
    case 'create_table': return db.createTable(op.table, op.fields)
    case 'add_fields': return db.addFields(op.table, op.fields)
    case 'write_lp': return db.writeLp(op.text, { precision: op.precision ?? 'ns' })
    case 'append':
      return db.transaction((w) => {
        for (const r of op.rows) {
          const fields = Object.fromEntries(Object.entries(r.fields).map(([k, v]) => [k, value(v)]))
          w.append(r.table, r.tags ?? null, r.time, fields)
        }
      })
    default: throw new Error(`unknown setup op ${op.op}`)
  }
}

function run(db, c) {
  if ('sql' in c) {
    let params = c.params
    if (Array.isArray(params)) params = params.map(value)
    else if (params) params = Object.fromEntries(Object.entries(params).map(([k, v]) => [k, value(v)]))
    return db.sql(c.sql, { params })
  }
  if ('query' in c) return db.query(build(c.query))
  if ('latest' in c) return db.latest(c.latest.table, c.latest.fields)
  throw new Error(`a case needs sql, query or latest: ${c.name}`)
}

function errorName(e) {
  return ERRORS[e?.code] ?? `${e?.name}: ${e?.message}`
}

function same(ty, want, got) {
  if (want === null || got === null) return want === got
  if (ty === 'f64') {
    if (typeof want === 'string') return Object.is(SPECIAL[want], got)
    return Object.is(Number(want), got)
  }
  if (ty === 'i64' || ty === 'timestamp') return BigInt(want) === got
  return want === got
}

function rowsOf(r) {
  const cols = r.getColumns()
  const nulls = r.getNulls()
  const names = r.columns
  return Array.from({ length: r.numRows }, (_, i) =>
    names.map((n) => (nulls[n]?.[i] ? null : cols[n][i])),
  )
}

const files = existsSync(CASES) ? readdirSync(CASES).filter((f) => f.endsWith('.json')).sort() : []

test('conformance cases exist', () => {
  assert.ok(files.length > 0, `no cases in ${CASES}`)
})

for (const file of files) {
  const doc = parse(readFileSync(join(CASES, file), 'utf8'))
  test(file, async (t) => {
    const dir = mkdtempSync(join(tmpdir(), 'tritan-conformance-'))
    const db = await tritan.open(join(dir, 'db'), { precision: doc.precision ?? 'ms' })
    try {
      for (const [i, op] of (doc.setup ?? []).entries()) {
        if ('error' in op) {
          await assert.rejects(setup(db, op), (e) => {
            assert.equal(errorName(e), op.error, `setup ${i}`)
            return true
          })
        } else {
          await setup(db, op)
        }
      }
      for (const c of doc.cases ?? []) {
        await t.test(c.name, async () => {
          if ('error' in c) {
            await assert.rejects(run(db, c), (e) => {
              assert.equal(errorName(e), c.error)
              return true
            })
            return
          }
          const r = await run(db, c)
          const got = r.columns.map((n, i) => [n, r.kinds[i]])
          assert.deepEqual(got, c.columns)
          const rows = rowsOf(r)
          assert.equal(rows.length, c.rows.length, `rows: ${JSON.stringify(rows, (_, v) => (typeof v === 'bigint' ? `${v}` : v))}`)
          c.rows.forEach((want, i) => {
            want.forEach((w, j) => {
              const [name, ty] = c.columns[j]
              assert.ok(same(ty, w, rows[i][j]), `row ${i}, column ${name}: want ${w}, got ${rows[i][j]}`)
            })
          })
        })
      }
    } finally {
      await db.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })
}
