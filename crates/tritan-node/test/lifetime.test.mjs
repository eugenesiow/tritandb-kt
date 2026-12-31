// Lifetimes and leaks. Leak tests need the collector exposed: node --expose-gc --test test/*.test.mjs
import { test, describe, beforeEach, afterEach } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
const { open, Query, avg, max, TritanError, AbortError } = await import(
  process.env.TRITAN_NODE_PACKAGE ?? '../index.mjs'
)

let dir
let path
beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'tritan-node-life-'))
  path = join(dir, 'db')
})
afterEach(() => rmSync(dir, { recursive: true, force: true }))

async function filled(rows = 3600) {
  const db = await open(path, { precision: 'ms' })
  const time = BigInt64Array.from({ length: rows }, (_, i) => BigInt(i) * 1000n)
  await db.write('m', { time, k: new Array(rows).fill('a'), v: Float64Array.from(time, Number) }, { tags: ['k'] })
  return db
}

const settle = async () => {
  // Finalizers of external buffers run after collection; give them turns of the loop.
  for (let i = 0; i < 3; i++) {
    globalThis.gc()
    await new Promise((r) => setImmediate(r))
  }
}

describe('lifetimes', () => {
  test('a writer dropped mid-transaction writes nothing', async () => {
    const db = await open(path)
    await db.createTable('m', { v: 'f64' })
    let w = db.writer()
    for (let t = 0; t < 100; t++) w.append('m', null, t, { v: 1 })
    w = null
    if (globalThis.gc) await settle()
    assert.equal((await db.sql('SELECT v FROM m')).numRows, 0)
    await db.close()
  })

  test('a writer outliving close fails cleanly', async () => {
    const db = await open(path)
    await db.createTable('m', { v: 'f64' })
    const w = db.writer()
    w.append('m', null, 0, { v: 1 })
    await db.close()
    await assert.rejects(async () => {
      w.append('m', null, 1, { v: 1 })
      await w.commit()
    }, TritanError)
    const again = await open(path)
    assert.equal((await again.sql('SELECT v FROM m')).numRows, 0)
    await again.close()
  })

  test('results outlive their database', async () => {
    const db = await filled()
    const r = await db.sql('SELECT time, k, v FROM m')
    await db.close()
    if (globalThis.gc) await settle()
    assert.equal(r.getColumns().v[3599], 3_599_000)
    assert.ok(r.toArrowIPC().length > 0)
  })

  test('typed arrays from a result outlive the result', async () => {
    const db = await filled()
    let r = await db.sql('SELECT time, v FROM m')
    const { v } = r.getColumns()
    r = null
    await db.close()
    if (globalThis.gc) await settle()
    assert.equal(v.length, 3600)
    assert.equal(v[1234], 1_234_000)
  })
})

function rss() {
  return process.memoryUsage().rss
}

describe('leaks', { skip: globalThis.gc ? false : 'run with node --expose-gc' }, () => {
  // Warm up, then run many more rounds: a leak of even one small result per round
  // (3,600 rows, about 60 KB) would grow memory by tens of megabytes.
  const ROUNDS = 400
  const ALLOWED = 24 << 20

  async function steady(step, rounds = ROUNDS) {
    for (let i = 0; i < rounds / 4; i++) await step(i)
    await settle()
    const before = rss()
    for (let i = 0; i < rounds * 2; i++) await step(i)
    await settle()
    const grew = rss() - before
    assert.ok(grew < ALLOWED, `memory grew ${grew >> 20} MB`)
  }

  test('queries and every result form', async () => {
    const db = await filled()
    const q = Query.table('m').bucket('1m', avg('v'), max('v'))
    const aborted = new AbortController()
    aborted.abort()
    await steady(async () => {
      const r = await db.sql('SELECT time, k, v FROM m WHERE k = $1', { params: ['a'] })
      r.getColumns()
      r.getRows()
      r.toArrowIPC()
      ;(await db.query(q)).getColumns()
      await db.sql('SELECT time, v FROM m') // never read
      await db.latest('m')
      await db.sql('SELECT nope FROM m').catch((e) => assert.equal(e.code, 'TRITAN_SQL'))
      await db.sql('SELECT * FROM m', { signal: aborted.signal }).catch((e) => assert.ok(e instanceof AbortError))
    })
    await db.close()
  })

  test('writes: columnar, IPC, and rolled back or dropped writers', async () => {
    const db = await filled()
    const ipc = (await db.sql('SELECT * FROM m')).toArrowIPC()
    const other = await open(join(dir, 'other'), { precision: 'ms' })
    await steady(async (i) => {
      const w = db.writer()
      for (let t = 0; t < 1000; t++) w.append('m', { k: 'b' }, t, { v: 1 })
      w.rollback()
      db.writer().append('m', { k: 'c' }, 0, { v: 1 }) // dropped without commit
      if (i % 20 === 0) {
        await other.write(`t${i % 3}`, ipc, { tags: ['k'] })
        await other.write(`c${i % 3}`, { time: [0, 1], k: ['x', 'y'], v: [1, 2] }, { tags: ['k'] })
      }
    })
    assert.equal((await db.sql("SELECT v FROM m WHERE k = 'b'")).numRows, 0)
    await other.close()
    await db.close()
  })

  test('open and close', async () => {
    await (await filled(10)).close()
    await steady(async () => {
      const db = await open(path)
      ;(await db.sql('SELECT v FROM m')).getRows()
      await db.close()
    }, 60)
  })
})

describe('zero copy', () => {
  test('result values reach JavaScript in the buffers Rust built', async () => {
    const db = await open(path, { precision: 'ms' })
    try {
      const n = 4096
      const time = BigInt64Array.from({ length: n }, (_, i) => BigInt(i))
      await db.write(
        'm',
        {
          time,
          k: new Array(n).fill('a'),
          f: Float64Array.from(time, Number),
          i: BigInt64Array.from(time),
          b: Array.from(time, (t) => t % 2n === 0n),
        },
        { tags: ['k'] },
      )
      const r = await db.sql('SELECT time, k, f, i, b FROM m')
      const seen = r._valueAddresses()
      assert.deepEqual(seen.map((c) => c.name), ['time', 'k', 'f', 'i', 'b'])
      for (const c of seen) {
        if (c.name === 'k') {
          assert.equal(c.rust, 0)
          continue
        }
        assert.notEqual(c.rust, 0, c.name)
        assert.equal(c.js, c.rust, `${c.name} was copied`)
      }
    } finally {
      await db.close()
    }
  })
})
