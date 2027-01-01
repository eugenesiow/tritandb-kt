// TritanDB for Node.js: the public API over the native addon.
//
// Everything that touches disk or runs a query returns a Promise and runs on the libuv thread
// pool. Writer.append only buffers, so it is synchronous. Errors are TritanErrors with a
// `code` (TRITAN_INVALID, TRITAN_SQL, ...); an aborted query rejects with an AbortError.
'use strict'

const native = require('./native.js')

const MS_PER_SECOND = 1000n
const SAFE = Number.MAX_SAFE_INTEGER

/** An error from TritanDB; `code` says what kind (see the README). */
class TritanError extends Error {
  constructor(message, code) {
    super(message)
    this.name = 'TritanError'
    this.code = code
  }
}

/** A query stopped by its AbortSignal. */
class AbortError extends Error {
  constructor(message = 'The operation was aborted') {
    super(message)
    this.name = 'AbortError'
    this.code = 'ABORT_ERR'
  }
}

const CODED = /^(TRITAN_[A-Z]+|ABORT_ERR): ([\s\S]*)$/

function convertError(e) {
  if (!(e instanceof Error)) return e
  if (e instanceof TritanError || e instanceof AbortError) return e
  const m = CODED.exec(e.message)
  if (m) {
    return m[1] === 'ABORT_ERR' ? new AbortError(m[2]) : new TritanError(m[2], m[1])
  }
  if (e.name === 'AbortError' || e.code === 'Cancelled') return new AbortError()
  if (e.code === 'InvalidArg' || e.code === 'NumberExpected' || e.code === 'StringExpected' ||
      e.code === 'ObjectExpected' || e.code === 'BigintExpected') {
    const t = new TypeError(e.message)
    t.code = 'ERR_INVALID_ARG_TYPE'
    return t
  }
  return e
}

/** Runs `f` (sync or async), converting native errors. */
async function run(f) {
  try {
    return await f()
  } catch (e) {
    throw convertError(e)
  }
}

function runSync(f) {
  try {
    return f()
  } catch (e) {
    throw convertError(e)
  }
}

function checkSignal(signal) {
  if (signal?.aborted) throw new AbortError()
}

const PER_SECOND = { s: 1n, ms: 1000n, us: 1_000_000n, ns: 1_000_000_000n }

function floorDiv(a, b) {
  const q = a / b
  return a % b !== 0n && (a < 0n) !== (b < 0n) ? q - 1n : q
}

/**
 * A time for the native side: a bigint in database units, or an RFC 3339 string. Accepts
 * bigints and numbers (database units; numbers must be safe integers), Dates and strings.
 */
function units(t, perSecond) {
  if (typeof t === 'bigint') return t
  if (typeof t === 'number') {
    if (!Number.isSafeInteger(t)) {
      throw new TritanError(`a time as a number must be a safe integer in database units, not ${t}`, 'TRITAN_INVALID')
    }
    return BigInt(t)
  }
  if (t instanceof Date) {
    const ms = t.getTime()
    if (Number.isNaN(ms)) throw new TritanError('invalid Date', 'TRITAN_INVALID')
    return floorDiv(BigInt(ms) * perSecond, MS_PER_SECOND)
  }
  if (typeof t === 'string') return t
  throw new TypeError(`a time must be a bigint, number, Date or RFC 3339 string, not ${typeof t}`)
}

/** A duration string: strings pass through; numbers are milliseconds. */
function duration(d) {
  if (typeof d === 'string') return d
  if (typeof d === 'number' && d > 0 && Number.isFinite(d)) return `${d}ms`
  throw new TypeError('a duration must be a string ("15m") or a positive number of milliseconds')
}

// --- Query builder -------------------------------------------------------------------------

/** An aggregate over one field, made by count(), avg(), ... */
class Agg {
  constructor(fn, field, params = []) {
    this.fn = fn
    this.field = field
    this.params = Object.freeze(params)
    Object.freeze(this)
  }
}

const aggregates = {}
for (const fn of ['count', 'sum', 'avg', 'min', 'max', 'first', 'last', 'm4', 'increase', 'rate']) {
  aggregates[fn] = (field) => new Agg(fn, field)
}
aggregates.timeWeightedAvg = (field) => new Agg('time_weighted_avg', field)
aggregates.histogramCount = (field) => new Agg('histogram_count', field)
aggregates.histogramSum = (field) => new Agg('histogram_sum', field)
aggregates.histogramAvg = (field) => new Agg('histogram_avg', field)
aggregates.histogramQuantile = (q, field) => new Agg('histogram_quantile', field, [q])
aggregates.histogramFraction = (lo, hi, field) => new Agg('histogram_fraction', field, [lo, hi])

function aggArgs(aggs) {
  return aggs.map((a) => {
    if (!(a instanceof Agg)) throw new TypeError('expected aggregates such as avg("temp")')
    return [a.fn, a.field, ...a.params.map((p) => {
      if (typeof p !== 'number') throw new TypeError(`${a.fn}: expected a number, got ${typeof p}`)
      return typed(p)
    })]
  })
}

/** A query value with its type spelled out (JSON has one number type and no bigint). */
function typed(v) {
  if (typeof v === 'bigint') return { i64: v.toString() }
  if (typeof v === 'number') {
    if (Number.isNaN(v)) return { f64: 'NaN' }
    if (v === Infinity) return { f64: 'Infinity' }
    if (v === -Infinity) return { f64: '-Infinity' }
    return { f64: v }
  }
  if (typeof v === 'string' || typeof v === 'boolean') return v
  throw new TypeError(`cannot compare with ${v === null ? 'null' : typeof v}`)
}

// Arguments resolved when the query runs (times need the database's unit).
class TimeArg {
  constructor(t) {
    this.t = t
  }
}
class DurationArg {
  constructor(d) {
    this.d = d
  }
}
class ValueArg {
  constructor(v) {
    this.v = v
  }
}

/**
 * A query on one table, built step by step; each method returns a new Query.
 *
 *     Query.table('weather').where({ station: 'KLAS' }).time(start, end)
 *       .bucket('1h', avg('temp'), max('wind')).fill('linear')
 */
class Query {
  #table
  #steps

  constructor(table, steps = []) {
    if (typeof table !== 'string') throw new TypeError('a query needs a table name')
    this.#table = table
    this.#steps = steps
    Object.freeze(this)
  }

  static table(table) {
    return new Query(table)
  }

  #with(step) {
    return new Query(this.#table, [...this.#steps, step])
  }

  /** Keeps series whose tags match: { station: 'KLAS' }, or a list for any of several values. */
  where(tags) {
    return this.#with(['where', { ...tags }])
  }

  /** Keeps series whose tag differs: { station: 'KLAS' }. */
  whereNot(tags) {
    return this.#with(['where_not', { ...tags }])
  }

  /** Keeps rows whose field compares to a constant: filter('temp', '>', 20). */
  filter(field, op, value) {
    return this.#with(['filter', field, op, new ValueArg(value)])
  }

  /** The time range [start, end); either end may be null (unbounded). */
  time(start = null, end = null) {
    return this.#with(['time', new TimeArg(start), new TimeArg(end)])
  }

  /** Selects these fields (raw queries); by default all. */
  fields(...names) {
    return this.#with(['fields', ...names])
  }

  /** Aggregates over the whole range. */
  aggregate(...aggs) {
    return this.#with(['aggregate', ...aggArgs(aggs)])
  }

  /** Aggregates per time bucket: bucket('1h', avg('temp')); a number width is milliseconds. */
  bucket(width, ...aggs) {
    return this.#with(['bucket', new DurationArg(width), ...aggArgs(aggs)])
  }

  /** Groups aggregates by these tags instead of per series; no tags means one group. */
  groupBy(...tags) {
    return this.#with(['group_by', ...tags])
  }

  /** How empty buckets are filled: 'none' (the default), 'null', 'previous' or 'linear'. */
  fill(how) {
    return this.#with(['fill', how])
  }

  /** Adds a simple moving average of a field over a time window (raw queries). */
  sma(field, window) {
    return this.#with(['sma', field, new DurationArg(window)])
  }

  /** Adds an exponential moving average of a field with time constant tau (raw queries). */
  ema(field, tau) {
    return this.#with(['ema', field, new DurationArg(tau)])
  }

  /** The wire form, with times in database units. */
  _spec(perSecond) {
    const steps = this.#steps.map((step) =>
      step.map((a) => {
        if (a instanceof TimeArg) {
          if (a.t === null || a.t === undefined) return null
          const u = units(a.t, perSecond)
          return typeof u === 'bigint' ? { i64: u.toString() } : u
        }
        if (a instanceof DurationArg) return duration(a.d)
        if (a instanceof ValueArg) return typed(a.v)
        return a
      }),
    )
    return JSON.stringify({ table: this.#table, steps })
  }

  toString() {
    return `Query(${this._spec(1000n)})`
  }
}

// --- Results -------------------------------------------------------------------------------

/**
 * A query result. It can be read any number of times: getRows(), getColumns(),
 * toArrowIPC(), or iterated row by row.
 */
class Result {
  #native
  #perSecond
  #data

  constructor(n) {
    this.#native = n
    this.#perSecond = BigInt(n.perSecond)
  }

  /** Column names, in order. */
  get columns() {
    return this.#native.columns
  }

  /** Column kinds: 'timestamp', 'str', 'f64', 'i64' or 'bool'. */
  get kinds() {
    return this.#native.kinds
  }

  get numRows() {
    return this.#native.numRows
  }

  get length() {
    return this.#native.numRows
  }

  #columnData() {
    if (!this.#data) {
      this.#data = this.#native.columnData()
      for (const c of this.#data) {
        // Tags arrive dictionary-encoded; rows share the dictionary's strings.
        if (c.codes) c.str = Array.from(c.codes, (i) => c.dict[i])
      }
    }
    return this.#data
  }

  /**
   * Columns by name. Times and i64 are BigInt64Arrays (times in database units), f64 are
   * Float64Arrays, booleans and strings are arrays with null where null. Numeric nulls hold
   * 0; getNulls() says which.
   */
  getColumns() {
    const out = {}
    for (const c of this.#columnData()) {
      if (c.f64) out[c.name] = c.f64
      else if (c.i64) out[c.name] = c.i64
      else if (c.bool) out[c.name] = Array.from(c.bool, (v, i) => (c.nulls?.[i] ? null : v === 1))
      else out[c.name] = c.str
    }
    return out
  }

  /** For each column with nulls, a Uint8Array with 1 where the row is null. */
  getNulls() {
    const out = {}
    for (const c of this.#columnData()) if (c.nulls) out[c.name] = c.nulls
    return out
  }

  /**
   * Rows as objects: times are Dates (to the millisecond; use getColumns() for exact
   * units), i64 values bigints, null where null.
   */
  getRows() {
    const cols = this.#columnData()
    const n = this.numRows
    const getters = cols.map((c) => {
      if (c.kind === 'timestamp') {
        return (i) => new Date(Number(floorDiv(c.i64[i] * MS_PER_SECOND, this.#perSecond)))
      }
      if (c.f64) return (i) => (c.nulls?.[i] ? null : c.f64[i])
      if (c.i64) return (i) => (c.nulls?.[i] ? null : c.i64[i])
      if (c.bool) return (i) => (c.nulls?.[i] ? null : c.bool[i] === 1)
      return (i) => c.str[i]
    })
    const rows = new Array(n)
    for (let i = 0; i < n; i++) {
      const row = {}
      for (let j = 0; j < cols.length; j++) row[cols[j].name] = getters[j](i)
      rows[i] = row
    }
    return rows
  }

  /**
   * Test hook, not API: per column, where Rust built its values and where the typed array
   * JavaScript receives keeps them (both 0 for strings). Equal addresses mean no copy.
   */
  _valueAddresses() {
    const { columns, addresses } = this.#native._columnDataWithAddresses()
    return columns.map((c, i) => {
      const values = c.f64 ?? c.i64 ?? c.bool
      return { name: c.name, rust: addresses[i], js: values ? native._addressOf(values) : 0 }
    })
  }

  /** The result as an Arrow IPC stream: pass it to apache-arrow's tableFromIPC. */
  toArrowIPC() {
    return this.#native.toArrowIpc()
  }

  *[Symbol.iterator]() {
    yield* this.getRows()
  }
}

// --- Writes --------------------------------------------------------------------------------

/** Buffers points and commits them as one atomic batch. Use one writer per transaction. */
class Writer {
  #native
  #perSecond

  constructor(n, perSecond) {
    this.#native = n
    this.#perSecond = perSecond
  }

  /**
   * Buffers a point: `tags` maps tag keys to values (or null), `time` is a bigint or number
   * (database units), a Date or an RFC 3339 string, and `fields` maps field names to values
   * (numbers are f64 unless the field is i64; bigints are i64). Missing fields are null.
   */
  append(table, tags, time, fields) {
    runSync(() => this.#native.append(table, tags ?? null, units(time, this.#perSecond), histograms(fields)))
  }

  /** Commits the buffered points; resolves to the commit's log sequence number. */
  commit() {
    return run(() => this.#native.commit())
  }

  /** Discards the buffered points. */
  rollback() {
    runSync(() => this.#native.rollback())
  }

  /** Points buffered. */
  get length() {
    return this.#native.length
  }
}

/** Fields with histogram objects sent as their JSON (NaN, unknown, becomes null). */
function histograms(fields) {
  if (fields === null || typeof fields !== 'object') return fields
  let out = fields
  for (const [k, v] of Object.entries(fields)) {
    if (v !== null && typeof v === 'object' && !(v instanceof Date)) {
      if (out === fields) out = { ...fields }
      out[k] = JSON.stringify(v)
    }
  }
  return out
}

const TYPED_INT = [Int8Array, Int16Array, Int32Array, Uint8Array, Uint16Array, Uint32Array]

/** A column for the native columnar write. `want` is the field's type, if it exists. */
function column(name, values, want, isTime, perSecond) {
  if (values instanceof Float64Array) return { name, f64: values }
  if (values instanceof BigInt64Array) return { name, i64: values }
  if (values instanceof Float32Array) return { name, f64: Float64Array.from(values) }
  if (values instanceof BigUint64Array) {
    return { name, i64: BigInt64Array.from(values, (v) => BigInt.asIntN(64, v)) }
  }
  if (TYPED_INT.some((T) => values instanceof T)) {
    return want === 'f64' && !isTime
      ? { name, f64: Float64Array.from(values) }
      : { name, i64: BigInt64Array.from(values, (v) => BigInt(v)) }
  }
  if (!Array.isArray(values)) {
    throw new TypeError(`column ${JSON.stringify(name)}: expected an array or a typed array`)
  }
  const label = JSON.stringify(name)
  const n = values.length
  let first = values.find((v) => v !== null && v !== undefined)
  if (!isTime && first !== null && typeof first === 'object' && !(first instanceof Date)) {
    // Histograms cross as their JSON, like a histogram column's values read back.
    values = values.map((v) => (v === null || v === undefined || typeof v === 'string' ? v : JSON.stringify(v)))
    first = values.find((v) => v !== null && v !== undefined)
  }
  if (isTime) {
    if (values.some((v) => v === null || v === undefined)) {
      throw new TritanError(`time column ${label} has nulls`, 'TRITAN_INVALID')
    }
    return typeof first === 'string'
      ? { name, time: values }
      : { name, i64: BigInt64Array.from(values, (v) => units(v, perSecond)) }
  }
  // One pass per column: values, plus nulls (allocated at the first one).
  let nulls
  const isNull = (v, i) => {
    if (v !== null && v !== undefined) return false
    nulls ??= new Uint8Array(n)
    nulls[i] = 1
    return true
  }
  const out = { name }
  if (first === undefined) {
    out.f64 = new Float64Array(n)
    if (n > 0) out.nulls = new Uint8Array(n).fill(1)
    return out
  }
  if (typeof first === 'bigint' || (typeof first === 'number' && want === 'i64')) {
    const a = new BigInt64Array(n)
    for (let i = 0; i < n; i++) {
      const v = values[i]
      if (isNull(v, i)) continue
      if (typeof v === 'number' && !Number.isSafeInteger(v)) {
        throw new TritanError(`column ${label} is i64: ${v} is not a safe integer`, 'TRITAN_INVALID')
      }
      a[i] = BigInt(v)
    }
    out.i64 = a
  } else if (typeof first === 'number') {
    const a = new Float64Array(n)
    for (let i = 0; i < n; i++) {
      const v = values[i]
      if (!isNull(v, i)) a[i] = v
    }
    out.f64 = a
  } else if (typeof first === 'boolean') {
    const a = new Uint8Array(n)
    for (let i = 0; i < n; i++) {
      const v = values[i]
      if (!isNull(v, i)) a[i] = v ? 1 : 0
    }
    out.bool = a
  } else if (typeof first === 'string') {
    // Dictionary-encoded: each distinct string crosses once (tags repeat a lot).
    const index = new Map()
    const dict = []
    const codes = new Uint32Array(n)
    for (let i = 0; i < n; i++) {
      const v = values[i]
      if (isNull(v, i)) continue
      let c = index.get(v)
      if (c === undefined) {
        c = dict.length
        index.set(v, c)
        dict.push(v)
      }
      codes[i] = c
    }
    if (dict.length === 0) dict.push('')
    out.dict = dict
    out.codes = codes
  } else {
    throw new TypeError(`column ${label}: cannot store ${typeof first} values`)
  }
  out.nulls = nulls
  return out
}

// --- Database ------------------------------------------------------------------------------

function fieldLists(fields) {
  const entries = Object.entries(fields ?? {})
  return [entries.map(([k]) => k), entries.map(([, v]) => v)]
}

/** An open database. Share it freely; queries run in parallel on the thread pool. */
class Db {
  #native
  #perSecond

  constructor(n) {
    this.#native = n
    this.#perSecond = PER_SECOND[n.precision]
  }

  get path() {
    return this.#native.path
  }

  /** The timestamp unit: 's', 'ms', 'us' or 'ns'. */
  get precision() {
    return this.#native.precision
  }

  /** Creates a table with typed fields, in this order: { temp: 'f64', n: 'i64' }. */
  createTable(name, fields) {
    return run(() => this.#native.createTable(name, ...fieldLists(fields)))
  }

  /** Adds fields to a table. */
  addFields(table, fields) {
    return run(() => this.#native.addFields(table, ...fieldLists(fields)))
  }

  /** Table names, in creation order. */
  tables() {
    return run(() => this.#native.tables())
  }

  /** A table's fields as { name: type }, or null if there is no such table. */
  async table(name) {
    const fields = await run(() => this.#native.table(name))
    if (fields === null) return null
    return Object.fromEntries(fields.map((f) => [f.name, f.type]))
  }

  /** The tags of each series of a table, optionally only those matching `where`. */
  series(table, where) {
    return run(() => this.#native.series(table, where ?? null))
  }

  /** A writer; nothing is written until commit(). */
  writer() {
    return new Writer(this.#native.writer(), this.#perSecond)
  }

  /**
   * Runs `fn(writer)` and commits when it resolves, or rolls back if it throws. Resolves to
   * what `fn` returned.
   */
  async transaction(fn) {
    const w = this.writer()
    let out
    try {
      out = await fn(w)
    } catch (e) {
      w.rollback()
      throw e
    }
    await w.commit()
    return out
  }

  /**
   * Writes many rows in one commit. `data` is an Arrow IPC stream (a Uint8Array, as
   * apache-arrow's tableToIPC makes) or an object of columns ({ time: [...], temp:
   * Float64Array, ... }). `tags` names the tag columns; `time` the time column (default
   * 'time'). Missing tables and fields are created.
   */
  async write(table, data, { tags = [], time = 'time' } = {}) {
    if (data instanceof Uint8Array) {
      return run(() => this.#native.writeIpc(table, data, tags, time))
    }
    if (data === null || typeof data !== 'object') {
      throw new TypeError('write: expected an Arrow IPC stream (Uint8Array) or an object of columns')
    }
    const have = (await this.table(table)) ?? {}
    const cols = runSync(() =>
      Object.entries(data).map(([name, values]) =>
        column(name, values, have[name], name === time, this.#perSecond),
      ),
    )
    return run(() => this.#native.writeColumns(table, cols, tags, time))
  }

  /** Writes InfluxDB line protocol in one commit; `precision` is the timestamps' unit. */
  writeLp(text, { precision = 'ns' } = {}) {
    return run(() => this.#native.writeLp(text, precision))
  }

  /**
   * Runs SQL. `params` binds $1, $2, ... (an array) or $name (an object): strings, numbers
   * (f64), bigints (i64), booleans, or Dates (times in database units).
   */
  sql(query, { params, signal } = {}) {
    return run(async () => {
      checkSignal(signal)
      let p = params ?? null
      if (Array.isArray(p)) p = p.map((v) => this.#param(v))
      else if (p !== null) p = Object.fromEntries(Object.entries(p).map(([k, v]) => [k, this.#param(v)]))
      return new Result(await this.#native.sql(query, p, signal ?? null))
    })
  }

  #param(v) {
    return v instanceof Date ? units(v, this.#perSecond) : v
  }

  /** Runs a builder query. */
  query(q, { signal } = {}) {
    if (!(q instanceof Query)) throw new TypeError('query: expected a Query')
    return run(async () => {
      checkSignal(signal)
      return new Result(await this.#native.query(q._spec(this.#perSecond), signal ?? null))
    })
  }

  /** The last value of each field (or of `fields`) per series. */
  latest(table, fields, { signal } = {}) {
    return run(async () => {
      checkSignal(signal)
      return new Result(await this.#native.latest(table, fields ?? null, signal ?? null))
    })
  }

  /** Makes every commit so far durable. */
  sync() {
    return run(() => this.#native.sync())
  }

  /** Seals buffered points into segment files and trims the log. */
  checkpoint() {
    return run(() => this.#native.checkpoint())
  }

  /** Compacts every closed day now; resolves to how many days were rewritten. */
  compact() {
    return run(() => this.#native.compact())
  }

  /** Drops whole days older than `time`. */
  dropBefore(time) {
    return run(() => {
      const t = units(time, this.#perSecond)
      if (typeof t === 'string') throw new TypeError('dropBefore: give a bigint, number or Date')
      return this.#native.dropBefore(t)
    })
  }

  /** Storage statistics. */
  stats() {
    return run(() => this.#native.stats())
  }

  /** Checkpoints and closes the database, for every handle on it. */
  close() {
    return run(() => this.#native.close())
  }
}

// `await using db = await open(...)` closes it (where the runtime has Symbol.asyncDispose).
if (typeof Symbol.asyncDispose === 'symbol') {
  Db.prototype[Symbol.asyncDispose] = function () {
    return this.close()
  }
}

/**
 * Opens (or creates) the database in `path`. `precision` ('s', 'ms', 'us', 'ns') applies when
 * it is created; `sync` is 'always', 'never' or an interval such as '1s'. Opening a directory
 * already open in this process returns the same database.
 */
async function open(path, { precision, sync, retentionDays } = {}) {
  return new Db(await run(() => native.open(path, { precision, sync, retentionDays })))
}

module.exports = {
  open,
  Db,
  Writer,
  Result,
  Query,
  Agg,
  TritanError,
  AbortError,
  ...aggregates,
}
