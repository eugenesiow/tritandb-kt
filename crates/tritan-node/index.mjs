// ES module entry: the same API as index.js.
import tritan from './index.js'

export const {
  open, Db, Writer, Result, Query, Agg, TritanError, AbortError,
  count, sum, avg, min, max, first, last, m4, timeWeightedAvg, increase, rate,
  histogramCount, histogramSum, histogramAvg, histogramQuantile, histogramFraction,
} = tritan
export default tritan
