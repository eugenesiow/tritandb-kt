// Binding overhead: the Node API against the Rust API on the M4 benchmarks.
//
//     node bench/overhead.mjs [series] [days] [interval_s] [chunk_rows]
//
// Compare with (same arguments):
//
//     cargo run --release -p tritan --example bulk_ingest  [series] [days] [interval_s] [chunk_rows]
//     cargo run --release -p tritan --example cold_query   [series] [days] [interval_s]
//
// - Ingest: bulk_ingest.rs's generated rows, written with Db.write from typed arrays in chunks
//   (one commit each), against Writer::append_columns.
// - Cold queries: cold_query.rs's three queries (each trial reopens the database, so the block
//   cache is cold), through Db.query, including handing the columns to JavaScript.
//
// Build the addon with `npm run build` (release) first.
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { open, Query, avg, min, max, count, timeWeightedAvg } from '../index.mjs'

const T0 = 20_815n * 86_400_000n
const HOUR = 3_600_000n
const [series, days, stepS, chunk] = [50, 2, 1, 100_000].map((d, i) => Number(process.argv[2 + i] ?? d))
const step = BigInt(stepS * 1000)
const points = (days * 86_400_000) / (stepS * 1000)
const n = series * points

// Same formulas as bulk_ingest.rs.
const time = new BigInt64Array(n)
const host = new Array(n)
const temp = new Float64Array(n)
const hum = new Float64Array(n)
const cnt = new BigInt64Array(n)
const hosts = Array.from({ length: series }, (_, k) => `h${String(k).padStart(4, '0')}`)
for (let i = 0; i < n; i++) {
  const p = Math.floor(i / series)
  const s = i % series
  time[i] = T0 + BigInt(p) * step + BigInt((i * 31) % 1000)
  host[i] = hosts[s]
  temp[i] = ((i * 7919) % 400) / 10
  hum[i] = (Number((BigInt(i) * 104_729n) % 1000n)) / 10
  cnt[i] = BigInt(p)
}

const dir = mkdtempSync(join(tmpdir(), 'tritan-node-bench-'))
try {
  let db = await open(dir, { precision: 'ms', sync: 'never' })
  await db.createTable('m', { temp: 'f64', hum: 'f64', count: 'i64' })
  let t = performance.now()
  for (let lo = 0; lo < n; lo += chunk) {
    const hi = Math.min(lo + chunk, n)
    await db.write('m', {
      time: time.subarray(lo, hi),
      host: host.slice(lo, hi),
      temp: temp.subarray(lo, hi),
      hum: hum.subarray(lo, hi),
      count: cnt.subarray(lo, hi),
    }, { tags: ['host'] })
  }
  const secs = (performance.now() - t) / 1000
  await db.close()
  console.log(`node Db.write:       ${n} rows x 3 fields in ${secs.toFixed(2)} s = ${(n / secs / 1e6).toFixed(2)} M rows/s (chunks of ${chunk})`)

  const queries = [
    ['raw 1 h, all fields', (h, t0) => Query.table('m').where({ host: h }).time(t0, t0 + HOUR)],
    ['1 h in 1-min buckets: avg, max, count', (h, t0) =>
      Query.table('m').where({ host: h }).time(t0, t0 + HOUR).bucket('1m', avg('temp'), max('hum'), count('count'))],
    ['1 h aggregate: avg, min, max, time-weighted avg', (h, t0) =>
      Query.table('m').where({ host: h }).time(t0, t0 + HOUR)
        .aggregate(avg('temp'), min('temp'), max('temp'), timeWeightedAvg('temp'))],
  ]
  console.log(`${'query (cold block cache)'.padEnd(46)} ${'p50 µs'.padStart(9)} ${'p99 µs'.padStart(9)} ${'max µs'.padStart(9)} ${'rows'.padStart(7)}`)
  for (const [name, make] of queries) {
    const times = []
    let rows = 0
    for (let trial = 0; trial < 50; trial++) {
      db = await open(dir)
      const h = `h${String((trial * 37) % series).padStart(4, '0')}`
      const start = T0 + BigInt((trial * 7919) % (days * 24 - 1)) * HOUR
      const q = make(h, start)
      t = performance.now()
      const r = await db.query(q)
      r.getColumns()
      times.push((performance.now() - t) * 1000)
      rows = r.numRows
      await db.close()
    }
    times.sort((a, b) => a - b)
    const pct = (f) => times[Math.floor((times.length - 1) * f)]
    console.log(`${name.padEnd(46)} ${pct(0.5).toFixed(0).padStart(9)} ${pct(0.99).toFixed(0).padStart(9)} ${times.at(-1).toFixed(0).padStart(9)} ${String(rows).padStart(7)}`)
  }
} finally {
  rmSync(dir, { recursive: true, force: true })
}
