// A tour of the API, type-checked in CI (tsc --noEmit) and run there too (Node 24+ runs
// TypeScript directly). Run: node examples/quickstart.mts [directory]
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import {
  open, Query, avg, max, count, timeWeightedAvg, TritanError, AbortError,
  type Db, type Result, type Row,
} from 'tritandb'

const dir = process.argv[2] ?? mkdtempSync(join(tmpdir(), 'tritandb-example-'))

async function main(): Promise<void> {
  await using db: Db = await open(join(dir, 'db'), { precision: 'ms', sync: '1s' })
  await db.createTable('weather', { temp: 'f64', wind: 'f64', gusts: 'i64' })

  // Points, in a transaction.
  const appended: number = await db.transaction((w) => {
    for (let m = 0; m < 60; m++) {
      w.append('weather', { station: 'KLAS' }, new Date(Date.UTC(2026, 0, 1, 0, m)), {
        temp: 20 + m / 10,
        wind: m % 7,
        gusts: m % 3, // a safe-integer number fills an i64 field
      })
    }
    return w.length
  })
  console.log("appended", appended)

  // Columns, with nulls.
  const n: number = await db.write('weather', {
    time: [new Date(Date.UTC(2026, 0, 1, 1)), new Date(Date.UTC(2026, 0, 1, 2))],
    station: ['KSFO', 'KSFO'],
    temp: new Float64Array([14.5, 15]),
    wind: [3, null],
  }, { tags: ['station'] })
  console.log('wrote', n)
  await db.writeLp('weather,station=KJFK temp=1.5,gusts=2i 1767225600000', { precision: 'ms' })

  // SQL with parameters, and the builder.
  const r: Result = await db.sql(
    'SELECT time, station, temp FROM weather WHERE station = $s AND time >= $t ORDER BY time LIMIT 3',
    { params: { s: 'KLAS', t: new Date(Date.UTC(2026, 0, 1, 0, 30)) } },
  )
  const rows: Row[] = r.getRows()
  console.log(r.columns, r.kinds, rows[0])
  const { time, temp } = r.getColumns()
  console.log(time, temp, r.getNulls(), r.toArrowIPC().byteLength)

  const q = Query.table('weather').where({ station: ['KLAS', 'KSFO'] })
    .time(new Date(Date.UTC(2026, 0, 1)), new Date(Date.UTC(2026, 0, 1, 3)))
    .bucket('15m', avg('temp'), max('wind'), count('wind'), timeWeightedAvg('temp'))
    .fill('null')
  for (const row of await db.query(q, { signal: AbortSignal.timeout(5000) })) console.log(row)
  console.log((await db.latest('weather', ['temp'])).getRows())

  // Errors carry codes; aborted queries reject with AbortError.
  try {
    await db.sql('SELECT nope FROM weather')
  } catch (e) {
    if (e instanceof TritanError) console.log('error', e.code, e.message)
  }
  const ac = new AbortController()
  ac.abort()
  await db.query(q, { signal: ac.signal }).catch((e: unknown) => {
    console.log('aborted', e instanceof AbortError)
  })

  console.log(await db.tables(), await db.table('weather'), await db.series('weather'), await db.stats())
}

try {
  await main()
} finally {
  if (process.argv[2] === undefined) rmSync(dir, { recursive: true, force: true })
}
