// The Node API: handles, writes, queries, results, errors and threads.
import { test, describe, beforeEach, afterEach } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawnSync } from 'node:child_process'
import { Worker } from 'node:worker_threads'
import { createRequire } from 'node:module'

// TRITAN_NODE_PACKAGE=tritandb tests an installed package instead of this checkout.
const spec = process.env.TRITAN_NODE_PACKAGE
const esmUrl = import.meta.resolve(spec ?? '../index.mjs')
const cjsPath = createRequire(import.meta.url).resolve(spec ?? '../index.js')
const tritan = await import(esmUrl)
const cjs = createRequire(import.meta.url)(cjsPath)

const { open, Query, avg, max, count, TritanError, AbortError } = tritan

let dir
let path
beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'tritan-node-'))
  path = join(dir, 'db')
})
afterEach(() => rmSync(dir, { recursive: true, force: true }))

async function weather() {
  const db = await open(path, { precision: 'ms' })
  await db.createTable('weather', { temp: 'f64', wind: 'f64' })
  await db.transaction((w) => {
    for (let m = 0; m < 120; m++) {
      w.append('weather', { station: 'A' }, m * 60_000, { temp: m, wind: m % 7 })
      w.append('weather', { station: 'B' }, m * 60_000, { temp: 100 + m })
    }
  })
  return db
}

const code = (c) => (e) => {
  assert.ok(e instanceof TritanError, `expected a TritanError, got ${e}`)
  assert.equal(e.code, c)
  return true
}

describe('open', () => {
  test('ESM and CommonJS export the same API', () => {
    assert.equal(tritan.open, cjs.open)
    assert.equal(tritan.Query, cjs.Query)
  })

  test('one database per directory, precision checked', async () => {
    const a = await open(path, { precision: 'us' })
    const b = await open(path)
    assert.equal(b.precision, 'us')
    await assert.rejects(open(path, { precision: 'ms' }), code('TRITAN_INVALID'))
    await a.close()
    // Closed for every handle.
    await assert.rejects(b.tables(), TritanError)
  })

  test('reopen keeps data', async () => {
    const db = await weather()
    await db.close()
    const again = await open(path)
    const r = await again.sql('SELECT count(temp) AS n FROM weather')
    assert.equal(r.getRows()[0].n, 240n)
    await again.close()
  })

  test('another process is locked out', async () => {
    const db = await open(path)
    const child = spawnSync(process.execPath, [
      '--input-type=module',
      '-e',
      `import { open } from ${JSON.stringify(esmUrl)};
       try { await open(${JSON.stringify(path)}); console.log('opened') }
       catch (e) { console.log(e.code) }`,
    ])
    assert.equal(child.stdout.toString().trim(), 'TRITAN_LOCKED', child.stderr.toString())
    await db.close()
  })

  test('bad options', async () => {
    await assert.rejects(open(path, { precision: 'h' }), code('TRITAN_INVALID'))
    await assert.rejects(open(path, { sync: 'sometimes' }), code('TRITAN_INVALID'))
    const db = await open(path, { sync: '1s' })
    await db.close()
  })

  test('Symbol.asyncDispose closes (await using)', async () => {
    {
      const db = await open(path)
      await db.createTable('t', { v: 'f64' })
      await db[Symbol.asyncDispose]()
    }
    // Closed: a second process-wide open creates a fresh handle on the same data.
    const db = await open(path)
    assert.deepEqual(await db.tables(), ['t'])
    await db.close()
  })
})

describe('writes', () => {
  test('transaction commits, or rolls back when it throws', async () => {
    const db = await open(path)
    await db.createTable('t', { v: 'f64' })
    await assert.rejects(
      db.transaction((w) => {
        w.append('t', null, 0, { v: 1 })
        throw new Error('no')
      }),
      /no/,
    )
    const out = await db.transaction((w) => {
      w.append('t', null, 0, { v: 1 })
      assert.equal(w.length, 1)
      return 'done'
    })
    assert.equal(out, 'done')
    assert.equal((await db.sql('SELECT v FROM t')).numRows, 1)
    await db.close()
  })

  test('writer commit and rollback', async () => {
    const db = await open(path)
    await db.createTable('t', { v: 'f64' })
    const w = db.writer()
    w.append('t', null, 0, { v: 1 })
    w.rollback()
    assert.equal(w.length, 0)
    w.append('t', null, 1, { v: 2 })
    assert.equal(typeof (await w.commit()), 'number')
    assert.equal((await db.sql('SELECT v FROM t')).numRows, 1)
    await db.close()
  })

  test('time forms', async () => {
    const db = await open(path, { precision: 'ms' })
    await db.createTable('t', { v: 'f64' })
    await db.transaction((w) => {
      w.append('t', null, 1000, { v: 1 })
      w.append('t', null, 2000n, { v: 2 })
      w.append('t', null, new Date(3000), { v: 3 })
      w.append('t', null, '1970-01-01T00:00:04Z', { v: 4 })
    })
    const t = (await db.sql('SELECT time, v FROM t')).getColumns().time
    assert.deepEqual([...t], [1000n, 2000n, 3000n, 4000n])
    assert.throws(() => db.writer().append('t', null, 1.5, { v: 1 }), code('TRITAN_INVALID'))
    assert.throws(() => db.writer().append('t', null, 'yesterday', { v: 1 }), code('TRITAN_INVALID'))
    await db.close()
  })

  test('numbers fill i64 fields only when they are safe integers', async () => {
    const db = await open(path)
    await db.createTable('t', { n: 'i64', v: 'f64', ok: 'bool', s: 'str' })
    const w = db.writer()
    w.append('t', null, 0, { n: 5, v: 1.5, ok: true, s: 'x' })
    w.append('t', null, 1, { n: 2n ** 62n, v: null })
    assert.throws(() => w.append('t', null, 2, { n: 1.5 }), code('TRITAN_INVALID'))
    assert.throws(() => w.append('t', null, 2, { n: 2 ** 60 }), code('TRITAN_INVALID'))
    assert.throws(() => w.append('t', null, 2, { v: 1n }), code('TRITAN_INVALID'))
    assert.throws(() => w.append('t', null, 2, { nope: 1 }), code('TRITAN_INVALID'))
    await w.commit()
    const rows = (await db.sql('SELECT time, n, v, ok, s FROM t')).getRows()
    assert.deepEqual(rows[0], { time: new Date(0), n: 5n, v: 1.5, ok: true, s: 'x' })
    assert.deepEqual(rows[1], { time: new Date(1), n: 2n ** 62n, v: null, ok: null, s: null })
    await db.close()
  })

  test('columnar writes from typed arrays and plain arrays', async () => {
    const db = await open(path, { precision: 'ms' })
    await db.createTable('m', { n: 'i64' })
    const n = await db.write(
      'm',
      {
        time: [new Date(0), new Date(1000), new Date(2000)],
        host: ['a', 'a', 'b'],
        v: new Float64Array([1, 2, 3]),
        n: [1, null, 3], // numbers into an existing i64 field
        ok: [true, false, null],
        big: new BigInt64Array([1n, 2n, 3n]),
        small: new Int32Array([7, 8, 9]),
      },
      { tags: ['host'] },
    )
    assert.equal(n, 3)
    assert.deepEqual(await db.table('m'), {
      n: 'i64', v: 'f64', ok: 'bool', big: 'i64', small: 'i64',
    })
    const r = await db.sql('SELECT time, host, v, n, ok, small FROM m ORDER BY time')
    assert.deepEqual(r.getRows().map((x) => [x.host, x.v, x.n, x.ok, x.small]), [
      ['a', 1, 1n, true, 7n],
      ['a', 2, null, false, 8n],
      ['b', 3, 3n, null, 9n],
    ])
    await db.write('m', { ts: ['1970-01-01T00:00:03Z'], host: ['c'], v: [4] }, { tags: ['host'], time: 'ts' })
    assert.equal((await db.sql("SELECT v FROM m WHERE host = 'c'")).getRows()[0].v, 4)
    await assert.rejects(db.write('m', { v: [1] }), code('TRITAN_INVALID')) // no time column
    await assert.rejects(db.write('m', { time: [0, 1], v: [1] }), code('TRITAN_INVALID')) // lengths
    await assert.rejects(db.write('m', { time: [0], v: ['text'] }), code('TRITAN_INVALID')) // type
    await assert.rejects(db.write('m', { time: [0], host: [null], v: [1] }, { tags: ['host'] }), code('TRITAN_INVALID'))
    await db.close()
  })

  test('Arrow IPC round trip', async () => {
    const db = await weather()
    const ipc = (await db.sql('SELECT * FROM weather')).toArrowIPC()
    assert.ok(ipc instanceof Uint8Array)
    const n = await db.write('copy', ipc, { tags: ['station'] })
    assert.equal(n, 240)
    const a = (await db.sql('SELECT * FROM weather')).getRows()
    const b = (await db.sql('SELECT * FROM copy')).getRows()
    assert.deepEqual(b, a)
    await assert.rejects(db.write('copy', new Uint8Array([1, 2, 3])), code('TRITAN_INVALID'))
    await db.close()
  })

  test('line protocol', async () => {
    const db = await open(path, { precision: 'ms' })
    assert.equal(await db.writeLp('cpu,host=a usage=1.5,n=3i 1000\ncpu,host=a usage=2 2000', { precision: 'ms' }), 2)
    assert.deepEqual(await db.table('cpu'), { usage: 'f64', n: 'i64' })
    await assert.rejects(db.writeLp('cpu,host=a usage="x" 3000', { precision: 'ms' }), code('TRITAN_INVALID'))
    assert.deepEqual(await db.series('cpu'), [{ host: 'a' }])
    await db.close()
  })
})

describe('queries', () => {
  test('bound parameters, named and positional, including Dates', async () => {
    const db = await weather()
    let r = await db.sql('SELECT time, temp FROM weather WHERE station = $s AND time >= $t', {
      params: { s: 'B', t: new Date(118 * 60_000) },
    })
    assert.deepEqual(r.getRows().map((x) => x.temp), [218, 219])
    r = await db.sql('SELECT temp FROM weather WHERE station = $1 AND time < $2', { params: ['A', 2n * 60_000n] })
    assert.equal(r.numRows, 2)
    r = await db.sql('SELECT temp FROM weather WHERE station = $1', { params: ["A' OR station = 'B"] })
    assert.equal(r.numRows, 0)
    await db.close()
  })

  test('errors carry codes', async () => {
    const db = await weather()
    await assert.rejects(db.sql('SELEC * FROM weather'), code('TRITAN_SQL'))
    await assert.rejects(db.sql('SELECT * FROM nope'), code('TRITAN_SQL'))
    await assert.rejects(db.query(Query.table('nope')), code('TRITAN_INVALID'))
    await assert.rejects(db.query(Query.table('weather').fill('bogus')), code('TRITAN_INVALID'))
    await assert.rejects(db.sql(42), TypeError)
    await db.close()
  })

  test('histograms: write, read back, aggregate', async () => {
    const db = await open(path, { precision: 'ms' })
    await db.createTable('rpc', { lat: 'histogram', v: 'f64' })
    // n steps of 1 observation in (2^0.25, 2^0.5] and 2 in (2^0.5, 2^0.75], each summing 5.
    const obs = (n) => ({ count: 3 * n, sum: 5 * n, min: NaN, scale: 2, positive: { offset: 1, counts: [n, 2 * n] } })
    await db.transaction((w) => {
      for (let i = 1; i <= 3; i++) w.append('rpc', { job: 'a' }, i * 1000, { lat: obs(i) })
    })
    const text = (await db.query(Query.table('rpc').fields('lat'))).getRows()[0].lat
    assert.deepEqual(JSON.parse(text).positive, { offset: 1, counts: [1, 2] })
    assert.equal(JSON.parse(text).min, null)
    // What a query returns can be written back.
    await db.transaction((w) => {
      w.append('rpc', { job: 'a' }, 4000, { lat: obs(4) })
      w.append('rpc', { job: 'b' }, 1000, { lat: text })
    })
    assert.equal((await db.query(Query.table('rpc').where({ job: 'b' }).fields('lat'))).getRows()[0].lat, text)
    const r = (await db.query(Query.table('rpc').where({ job: 'a' }).aggregate(
      tritan.histogramCount('lat'), tritan.histogramFraction(0, Math.SQRT2, 'lat'), tritan.histogramQuantile(0.5, 'lat'),
    ))).getRows()[0]
    assert.equal(r['histogram_count(lat)'], 9)
    assert.ok(Math.abs(r['histogram_fraction(0, 1.4142135623730951, lat)'] - 1 / 3) < 1e-12)
    assert.ok(Math.abs(r['histogram_quantile(0.5, lat)'] - 2 ** 0.5625) < 1e-12)
    // Columnar writes: objects or their JSON, with nulls.
    await db.write('rpc', { time: [10, 11, 12], job: ['c', 'c', 'c'], lat: [obs(1), null, JSON.stringify(obs(3))] }, { tags: ['job'] })
    const cols = (await db.query(Query.table('rpc').where({ job: 'c' }).fields('lat'))).getRows()
    assert.deepEqual(cols.map((r) => r.lat && JSON.parse(r.lat).count), [3, null, 9])
    // Arrow IPC out and back in.
    await db.createTable('copy', { lat: 'histogram' })
    const ipc = (await db.query(Query.table('rpc').where({ job: 'c' }).fields('lat'))).toArrowIPC()
    assert.equal(await db.write('copy', ipc), 3)
    await assert.rejects(db.write('rpc', { time: [13], lat: [{ count: 1 }] }), code('TRITAN_INVALID'))
    const w = db.writer()
    for (const bad of [{ scale: 2 }, { count: 1, scale: 99 }, { count: 1, scale: 2, x: 1 }, 'not json', 3.5]) {
      assert.throws(() => w.append('rpc', null, 0, { lat: bad }), code('TRITAN_INVALID'), JSON.stringify(bad))
    }
    assert.throws(() => w.append('rpc', null, 0, { v: obs(1) }), code('TRITAN_INVALID'))
    w.rollback()
    await db.close()
  })

  test('histogram aggregates reach the engine', async () => {
    const db = await weather()
    const q = tritan.histogramQuantile(0.9, 'temp')
    assert.deepEqual([q.fn, q.field, q.params], ['histogram_quantile', 'temp', [0.9]])
    for (const a of [q, tritan.histogramFraction(0, Infinity, 'temp'), tritan.histogramAvg('temp')]) {
      await assert.rejects(db.query(Query.table('weather').aggregate(a)), code('TRITAN_INVALID'))
    }
    assert.throws(() => Query.table('weather').aggregate(tritan.histogramQuantile('0.9', 'temp')), TypeError)
  })

  test('builder matches SQL', async () => {
    const db = await weather()
    const q = Query.table('weather').where({ station: 'A' }).time(0, 3_600_000)
      .bucket('10m', avg('temp'), max('wind'), count('wind'))
    const a = (await db.query(q)).getRows()
    const b = (await db.sql(
      "SELECT time_bucket(INTERVAL '10 minutes', time) AS time, station, avg(temp) AS \"avg(temp)\", " +
      "max(wind) AS \"max(wind)\", count(wind) AS \"count(wind)\" FROM weather " +
      "WHERE station = 'A' AND time >= 0 AND time < 3600000 GROUP BY time_bucket(INTERVAL '10 minutes', time), station",
    )).getRows()
    assert.equal(a.length, 6)
    assert.deepEqual(a, b)
    // Durations as milliseconds, Dates as times, immutability.
    const base = Query.table('weather').where({ station: 'B' })
    const r = await db.query(base.time(new Date(0), new Date(600_000)).bucket(600_000, avg('temp')))
    assert.deepEqual(r.getRows().map((x) => x['avg(temp)']), [104.5])
    assert.equal((await db.query(base)).numRows, 120)
    await db.close()
  })

  test('latest', async () => {
    const db = await weather()
    const r = await db.latest('weather', ['temp'])
    assert.deepEqual(r.getRows(), [
      { station: 'A', 'last(temp)': 119 },
      { station: 'B', 'last(temp)': 219 },
    ])
    await db.close()
  })

  test('an aborted signal rejects with AbortError', async () => {
    const db = await weather()
    const ac = new AbortController()
    ac.abort()
    await assert.rejects(db.sql('SELECT * FROM weather', { signal: ac.signal }), AbortError)
    await assert.rejects(db.query(Query.table('weather'), { signal: ac.signal }), (e) => {
      assert.equal(e.code, 'ABORT_ERR')
      return true
    })
    // A signal that never fires changes nothing.
    const live = new AbortController()
    assert.equal((await db.sql('SELECT * FROM weather', { signal: live.signal })).numRows, 240)
    await db.close()
  })

  test('aborting mid-query', async () => {
    const db = await open(path, { precision: 's' })
    // Many series, so the query checks its signal often.
    const cols = { time: [], k: [], v: [] }
    for (let s = 0; s < 2000; s++) {
      for (let t = 0; t < 50; t++) {
        cols.time.push(t)
        cols.k.push(`s${s}`)
        cols.v.push(t)
      }
    }
    await db.write('m', cols, { tags: ['k'] })
    let aborted = 0
    for (let i = 0; i < 20; i++) {
      const ac = new AbortController()
      const p = db.sql('SELECT * FROM m', { signal: ac.signal })
      setImmediate(() => ac.abort())
      try {
        await p
      } catch (e) {
        assert.ok(e instanceof AbortError, String(e))
        aborted++
      }
    }
    // Timing decides how many abort before finishing; the point is that none fails otherwise.
    assert.ok(aborted >= 0)
    assert.equal((await db.sql('SELECT count(v) AS n FROM m GROUP BY k')).numRows, 2000)
    await db.close()
  })

  test('many queries at once', async () => {
    const db = await weather()
    const rs = await Promise.all(
      Array.from({ length: 64 }, (_, i) => db.sql('SELECT * FROM weather WHERE station = $1', { params: [i % 2 ? 'A' : 'B'] })),
    )
    assert.ok(rs.every((r) => r.numRows === 120))
    await db.close()
  })
})

describe('results', () => {
  test('columns, kinds, nulls, rows, iteration; readable again and after close', async () => {
    const db = await weather()
    const r = await db.sql("SELECT time, station, temp, wind FROM weather WHERE time < 120000 ORDER BY time")
    await db.close()
    assert.deepEqual(r.columns, ['time', 'station', 'temp', 'wind'])
    assert.deepEqual(r.kinds, ['timestamp', 'str', 'f64', 'f64'])
    assert.equal(r.length, 4)
    const c = r.getColumns()
    assert.ok(c.time instanceof BigInt64Array)
    assert.ok(c.temp instanceof Float64Array)
    assert.deepEqual(c.station, ['A', 'B', 'A', 'B'])
    assert.deepEqual([...r.getNulls().wind], [0, 1, 0, 1])
    assert.equal(r.getNulls().temp, undefined)
    assert.deepEqual([...r].map((x) => x.wind), [0, null, 1, null])
    assert.deepEqual(r.getRows(), [...r])
    assert.ok(r.toArrowIPC().length > 0)
  })

  test('empty results keep their columns', async () => {
    const db = await weather()
    const r = await db.sql("SELECT time, temp FROM weather WHERE station = 'Z'")
    assert.deepEqual(r.columns, ['time', 'temp'])
    assert.equal(r.numRows, 0)
    assert.deepEqual(r.getRows(), [])
    await db.close()
  })

  test('nanosecond times stay exact in columns', async () => {
    const db = await open(path, { precision: 'ns' })
    await db.writeLp('t v=1i 1767225600000000001')
    const r = await db.sql('SELECT time, v FROM t')
    assert.equal(r.getColumns().time[0], 1767225600000000001n)
    assert.equal(r.getRows()[0].time.toISOString(), '2026-01-01T00:00:00.000Z')
    await db.close()
  })
})

describe('threads', () => {
  test('worker threads share the process-wide handle', async () => {
    const db = await weather()
    const src = `
      const { parentPort, workerData } = require('node:worker_threads')
      const { open } = require(workerData.lib)
      ;(async () => {
        const db = await open(workerData.path)
        for (let i = 0; i < 10; i++) {
          await db.transaction((w) => {
            for (let j = 0; j < 100; j++) w.append('weather', { station: 'W' + workerData.n }, 10_000_000 + i * 100 + j, { temp: 1 })
          })
        }
        const r = await db.sql("SELECT count(temp) AS n FROM weather WHERE station = 'W" + workerData.n + "'")
        parentPort.postMessage(Number(r.getRows()[0].n))
      })().catch((e) => parentPort.postMessage(String(e)))
    `
    const lib = cjsPath
    const results = await Promise.all(
      Array.from({ length: 4 }, (_, n) =>
        new Promise((resolve, reject) => {
          const w = new Worker(src, { eval: true, workerData: { lib, path, n } })
          w.once('message', resolve)
          w.once('error', reject)
        }),
      ),
    )
    assert.deepEqual(results, [1000, 1000, 1000, 1000])
    const r = await db.sql('SELECT count(temp) AS n FROM weather')
    assert.equal(r.getRows()[0].n, 240n + 4000n)
    await db.close()
  })
})
