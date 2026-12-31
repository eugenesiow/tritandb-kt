# tritandb for Node.js

TritanDB is an embedded time-series database. It runs inside your Node.js process, with no
server. Write points or columns, query with SQL or a query builder, and read results as rows,
typed arrays or Arrow.

```sh
npm install tritandb
```

Prebuilt for Linux (glibc 2.28+ and musl) and macOS, on x64 and arm64. Needs Node.js 22 or
later.

**Documentation:** [tritandb.com/docs/node](https://tritandb.com/docs/node/)

```js
import { open, Query, avg, max } from 'tritandb'

await using db = await open('data/', { precision: 'ms', sync: '1s' })
await db.createTable('weather', { temp: 'f64', wind: 'f64' })

// A transaction commits when the callback resolves and rolls back if it throws.
await db.transaction((w) => {
  w.append('weather', { station: 'KLAS' }, new Date('2026-01-01T00:00:00Z'), { temp: 23.4, wind: 5.1 })
})

// Columnar writes: typed arrays or plain arrays, or an Arrow IPC stream.
await db.write('weather', {
  time: [new Date('2026-01-01T01:00:00Z'), new Date('2026-01-01T02:00:00Z')],
  station: ['KLAS', 'KLAS'],
  temp: new Float64Array([22.0, 21.5]),
}, { tags: ['station'] })

const r = await db.sql('SELECT time, temp FROM weather WHERE station = $s', { params: { s: 'KLAS' } })
r.getRows()      // [{ time: Date, temp: 23.4 }, ...]
r.getColumns()   // { time: BigInt64Array (database units), temp: Float64Array }
r.toArrowIPC()   // Uint8Array for apache-arrow's tableFromIPC

const q = Query.table('weather').where({ station: 'KLAS' })
  .time(new Date('2026-01-01'), new Date('2026-01-02'))
  .bucket('1h', avg('temp'), max('wind')).fill('linear')
const hourly = await db.query(q, { signal: AbortSignal.timeout(1000) })
```

## Notes

- **Async:** calls that touch the disk or run a query return promises and run on the libuv
  thread pool. `Writer.append` only buffers, so it is synchronous.
- **Times:** bigints and numbers are in database units (numbers must be safe integers). Dates
  and RFC 3339 strings are converted. `getColumns()` returns exact units and `getRows()`
  returns Dates.
- **Values:** numbers are f64 and bigints are i64. A safe-integer number can fill an i64 field.
- **Errors** are `TritanError`s with a `code`: `TRITAN_INVALID`, `TRITAN_SQL`,
  `TRITAN_CORRUPT`, `TRITAN_IO`, `TRITAN_POISONED`, `TRITAN_LOCKED` or `TRITAN_INTERNAL`. An
  aborted query rejects with an `AbortError`.
- **One handle per directory:** opening the same directory again in one process, from any
  worker thread, returns the same database. Another process gets `TRITAN_LOCKED`.
- **Arrow input:** `db.write` reads IPC streams with int64, float64, bool, utf8 and UTC
  timestamp columns.

## Building from source

Needs Rust (the version in `rust-toolchain.toml`) and Node.js 22+:

```sh
npm run build        # builds the addon and copies it next to native.js
npm test
```
