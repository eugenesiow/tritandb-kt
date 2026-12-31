# tritandb for Node.js

TritanDB, an embedded time-series database, inside your Node process: no server. Write points
or columns, query with SQL or a query builder, and get columns as typed arrays or the whole
result as Arrow.

```sh
npm install tritandb
```

npm picks the native addon for your platform; nothing is compiled on install. The API follows
the design in [the bindings plan](https://github.com/eugenesiow/tritandb-kt/blob/master/wiki/synthesis/language-bindings-api.md)
and passes the same conformance suite as the Rust library and the Python package.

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
r.toArrowIPC()   // Uint8Array: apache-arrow's tableFromIPC reads it

const q = Query.table('weather').where({ station: 'KLAS' })
  .time(new Date('2026-01-01'), new Date('2026-01-02'))
  .bucket('1h', avg('temp'), max('wind')).fill('linear')
const hourly = await db.query(q, { signal: AbortSignal.timeout(1000) })
```

## Notes

- **Promises everywhere** that disk or a query is involved; the work runs on the libuv thread
  pool, so the event loop never blocks. `Writer.append` only buffers, so it is synchronous.
- **Times:** bigints and numbers are database units (numbers must be safe integers); Dates
  and RFC 3339 strings are converted. Results give exact units in `getColumns()` and Dates in
  `getRows()`.
- **Values:** numbers are f64 and bigints i64. A number may fill an existing i64 field when it
  is a safe integer.
- **Errors** are `TritanError`s with a `code`: `TRITAN_INVALID`, `TRITAN_SQL`,
  `TRITAN_CORRUPT`, `TRITAN_IO`, `TRITAN_POISONED`, `TRITAN_LOCKED`, `TRITAN_INTERNAL`. An
  aborted query rejects with an `AbortError` (`code: 'ABORT_ERR'`).
- **One database per directory per process:** opening it again, from any worker thread, shares
  the handle. Another process gets `TRITAN_LOCKED`.
- **Arrow in:** `db.write` reads IPC streams of int64, float64, bool, utf8 and UTC timestamp
  columns (what `toArrowIPC()` produces). Other Arrow types are not read yet.
- Node 22 or later. Linux (glibc and musl, x64 and arm64) and macOS (x64 and arm64).

## Building from source

Needs Rust (the version in `rust-toolchain.toml`) and Node 22+:

```sh
npm run build        # cargo build --release, then copies the addon next to native.js
npm test             # the API tests and the shared conformance suite
node bench/overhead.mjs
```
