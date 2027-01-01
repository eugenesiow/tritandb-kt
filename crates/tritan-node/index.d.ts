// Types for tritandb, the Node.js binding of TritanDB.

export type Precision = 's' | 'ms' | 'us' | 'ns'
export type FieldType = 'f64' | 'i64' | 'bool' | 'str' | 'histogram'
export type ColumnKind = 'timestamp' | 'str' | 'f64' | 'i64' | 'bool'
/** A bigint or number (database units; numbers must be safe integers), a Date, or RFC 3339. */
export type Time = bigint | number | Date | string
/** A string ("15m", "1h", "1 day") or a number of milliseconds. */
export type Interval = string | number
/** Buckets of one sign: counts[i] is bucket offset + i. */
export interface HistogramBuckets {
  offset?: number
  counts?: number[]
}
/**
 * An exponential histogram, in the shape query results print it (as JSON text). Bucket i
 * covers (2^(i·2^-scale), 2^((i+1)·2^-scale)]. Missing or null sum, min and max are unknown.
 */
export interface Histogram {
  count: number
  scale: number
  sum?: number | null
  min?: number | null
  max?: number | null
  zero_threshold?: number
  zero_count?: number
  positive?: HistogramBuckets
  negative?: HistogramBuckets
}
/**
 * Numbers are f64 (or i64 for an i64 field, when a safe integer); bigints are i64. A histogram
 * field takes a Histogram or its JSON text.
 */
export type FieldValue = number | bigint | boolean | string | Histogram | null | undefined
export type Param = string | number | bigint | boolean | Date

export interface OpenOptions {
  /** The timestamp unit of a new database (default 'ms'). */
  precision?: Precision
  /** 'always', 'never' or an interval such as '1s'. */
  sync?: string
  /** Drop days older than this. */
  retentionDays?: number
}

/** Opens (or creates) a database; a directory already open in this process is shared. */
export function open(path: string, options?: OpenOptions): Promise<Db>

export interface WriteOptions {
  /** The tag columns. */
  tags?: string[]
  /** The time column (default 'time'). */
  time?: string
}

export type ColumnValues =
  | Float64Array
  | Float32Array
  | BigInt64Array
  | BigUint64Array
  | Int8Array
  | Int16Array
  | Int32Array
  | Uint8Array
  | Uint16Array
  | Uint32Array
  | Array<number | bigint | boolean | string | Date | null | undefined>

export interface Stats {
  tables: number
  series: number
  headRows: number
  headBytes: number
  blocks: number
  lastLsn: number
}

export class Db {
  private constructor()
  readonly path: string
  readonly precision: Precision
  createTable(name: string, fields: Record<string, FieldType>): Promise<void>
  addFields(table: string, fields: Record<string, FieldType>): Promise<void>
  tables(): Promise<string[]>
  table(name: string): Promise<Record<string, FieldType> | null>
  series(table: string, where?: Record<string, string>): Promise<Array<Record<string, string>>>
  writer(): Writer
  /** Commits when `fn` resolves; rolls back if it throws. */
  transaction<T>(fn: (w: Writer) => T | Promise<T>): Promise<T>
  /** An Arrow IPC stream (as apache-arrow's tableToIPC makes) or an object of columns. */
  write(table: string, data: Uint8Array | Record<string, ColumnValues>, options?: WriteOptions): Promise<number>
  writeLp(text: string, options?: { precision?: Precision }): Promise<number>
  sql(
    query: string,
    options?: { params?: Param[] | Record<string, Param>; signal?: AbortSignal },
  ): Promise<Result>
  query(q: Query, options?: { signal?: AbortSignal }): Promise<Result>
  latest(table: string, fields?: string[] | null, options?: { signal?: AbortSignal }): Promise<Result>
  sync(): Promise<void>
  checkpoint(): Promise<void>
  compact(): Promise<number>
  dropBefore(time: bigint | number | Date): Promise<void>
  stats(): Promise<Stats>
  close(): Promise<void>
  [Symbol.asyncDispose](): Promise<void>
}

export class Writer {
  private constructor()
  readonly length: number
  append(
    table: string,
    tags: Record<string, string> | null | undefined,
    time: Time,
    fields: Record<string, FieldValue>,
  ): void
  /** Resolves to the commit's log sequence number. */
  commit(): Promise<number>
  rollback(): void
}

export type Row = Record<string, Date | number | bigint | boolean | string | null>

export class Result implements Iterable<Row> {
  private constructor()
  readonly columns: string[]
  readonly kinds: ColumnKind[]
  readonly numRows: number
  readonly length: number
  /** Times and i64: BigInt64Array (times in database units); f64: Float64Array; others arrays. */
  getColumns(): Record<string, BigInt64Array | Float64Array | Array<boolean | null> | Array<string | null>>
  /** For each column with nulls, 1 where the row is null. */
  getNulls(): Record<string, Uint8Array>
  /** Rows; times as Dates (to the millisecond), i64 as bigints. */
  getRows(): Row[]
  /** An Arrow IPC stream: pass it to apache-arrow's tableFromIPC. */
  toArrowIPC(): Uint8Array
  [Symbol.iterator](): Iterator<Row>
}

export class Agg {
  private constructor()
  readonly fn: string
  readonly field: string
  /** Numeric parameters, such as histogramQuantile's q. */
  readonly params: readonly number[]
}
export function count(field: string): Agg
export function sum(field: string): Agg
export function avg(field: string): Agg
export function min(field: string): Agg
export function max(field: string): Agg
export function first(field: string): Agg
export function last(field: string): Agg
export function m4(field: string): Agg
export function timeWeightedAvg(field: string): Agg
/** A counter's increase: restarts count from zero; OTLP delta series are summed. */
export function increase(field: string): Agg
/** A counter's increase per second of the bucket or time range. */
export function rate(field: string): Agg
/** Observations a histogram field recorded in the bucket or time range. */
export function histogramCount(field: string): Agg
/** Sum of the observations a histogram field recorded. */
export function histogramSum(field: string): Agg
/** Mean of the observations a histogram field recorded. */
export function histogramAvg(field: string): Agg
/** The q quantile (0 to 1) of the observations a histogram field recorded. */
export function histogramQuantile(q: number, field: string): Agg
/** The fraction of the observations a histogram field recorded between lo and hi. */
export function histogramFraction(lo: number, hi: number, field: string): Agg

export class Query {
  constructor(table: string)
  static table(table: string): Query
  where(tags: Record<string, string | string[]>): Query
  whereNot(tags: Record<string, string>): Query
  filter(field: string, op: '=' | '==' | '!=' | '<' | '<=' | '>' | '>=', value: number | bigint | boolean | string): Query
  time(start?: Time | null, end?: Time | null): Query
  fields(...names: string[]): Query
  aggregate(...aggs: Agg[]): Query
  bucket(width: Interval, ...aggs: Agg[]): Query
  groupBy(...tags: string[]): Query
  fill(how: 'none' | 'null' | 'previous' | 'linear'): Query
  sma(field: string, window: Interval): Query
  ema(field: string, tau: Interval): Query
}

export type ErrorCode =
  | 'TRITAN_INVALID'
  | 'TRITAN_SQL'
  | 'TRITAN_CORRUPT'
  | 'TRITAN_IO'
  | 'TRITAN_POISONED'
  | 'TRITAN_LOCKED'
  | 'TRITAN_INTERNAL'

export class TritanError extends Error {
  readonly code: ErrorCode
}

export class AbortError extends Error {
  readonly code: 'ABORT_ERR'
}

declare const tritan: {
  open: typeof open
  Db: typeof Db
  Writer: typeof Writer
  Result: typeof Result
  Query: typeof Query
  Agg: typeof Agg
  TritanError: typeof TritanError
  AbortError: typeof AbortError
  count: typeof count
  sum: typeof sum
  avg: typeof avg
  min: typeof min
  max: typeof max
  first: typeof first
  last: typeof last
  m4: typeof m4
  timeWeightedAvg: typeof timeWeightedAvg
  increase: typeof increase
  rate: typeof rate
  histogramCount: typeof histogramCount
  histogramSum: typeof histogramSum
  histogramAvg: typeof histogramAvg
  histogramQuantile: typeof histogramQuantile
  histogramFraction: typeof histogramFraction
}
export default tritan
