---
title: In-database forecasting and time-series foundation models
type: concept
tags: [analytics, forecasting, ml, foundation-models, timesfm, chronos, iotdb, udf]
sources: [siow-2018-tritandb, https://iotdb.apache.org/UserGuide/latest-Table/AI-capability/AINode_apache.html, https://github.com/google-research/timesfm, https://arxiv.org/abs/2510.15821, https://huggingface.co/amazon/chronos-bolt-tiny, https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/bigqueryml-syntax-ai-forecast, https://learn.microsoft.com/kusto/query/series-decompose-forecast-function]
updated: 2026-12-28
---

# In-database forecasting

**TL;DR.** TritanDB shipped a seasonal ARIMA `FORECAST(?v, 30)` SPARQL extension (`src/main/kotlin/com/tritandb/engine/experimental/analytics/ArimaModel.kt`) ([[siow-2018-tritandb]], §8.2). In 2024–2026 the industry moved from *per-series fitted models* to **pre-trained time-series foundation models (TSFMs) exposed as table functions**: BigQuery `AI.FORECAST` (TimesFM 2.5/3.0), AlloyDB (TimesFM), Apache IoTDB **AINode** (`FORECAST(...)` with Timer-XL, Sundial, Chronos-2), and KQL `series_decompose_forecast` (classical decomposition). TSFMs are **zero-shot**: no training, one model for all series. Small ones now fit on edge hardware (Chronos-Bolt Tiny is 9 M params; TimesFM 2.5 is 200 M params with 16 k context). For a lightweight TSDB, the right design is a **pluggable `FORECAST` table function** with a cheap built-in default (ETS/Holt-Winters or seasonal-naive) and an **optional ONNX/sidecar TSFM**, fed by **regularised** input (TSFMs, like ARIMA, assume even spacing).

## Landscape
| System | Interface | Models | Notes |
|---|---|---|---|
| BigQuery ML | `AI.FORECAST(TABLE t, data_col=>…, timestamp_col=>…, horizon=>30)` | Built-in TimesFM 2.5 (default), 3.0 (preview, multivariate) | Context window limits vary by version (512 → 2048 → 15,360 quoted on different pages) ([docs](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/bigqueryml-syntax-ai-forecast)) |
| AlloyDB / AlloyDB Omni | Register a forecasting model, call from SQL | TimesFM | [docs](https://docs.cloud.google.com/alloydb/omni/linux/current/docs/ai/perform-time-series-forecasting) |
| Apache IoTDB AINode | `CREATE MODEL …`; `SELECT * FROM FORECAST(model_id=>…, …)` | Built-in timer_xl, sundial, chronos2; user-registered HF models; weights auto-downloaded | Separate Python node next to the DB ([AINode docs](https://iotdb.apache.org/UserGuide/latest-Table/AI-capability/AINode_apache.html)) |
| Azure Data Explorer (KQL) | `make-series` then `series_decompose_forecast()` | Seasonal-trend decomposition, auto seasonality | Classical, vectorised, no ML runtime ([docs](https://learn.microsoft.com/kusto/query/series-decompose-forecast-function)) |
| InfluxDB 3 | Python processing-engine plugins (schedule triggers) | Anything in Python | [[continuous-queries]] |
| TimescaleDB / Tiger Data | No built-in forecasting found; pgai targets LLM/embeddings | — | [pgai coverage](https://www.infoq.com/news/2024/11/timescale-pgai-vectorizer) |
| Prometheus | `predict_linear()`, `double_exponential_smoothing()` (experimental in 3.0) | Linear / Holt | [[promql]] |
| TritanDB (2018) | SPARQL `FORECAST(?v, n)` | Seasonal ARIMA | [[siow-2018-tritandb]] |

## TSFMs (as of late 2025)
| Model | Params | Context | Notes |
|---|---|---|---|
| TimesFM 2.5 (Google, 2025-09) | 200 M (down from 500 M in 2.0) | up to 16 k | [GitHub](https://github.com/google-research/timesfm) |
| Chronos-Bolt (Amazon) | 9 M / 21 M / 48 M / 205 M | 2048 | Up to 250× faster, 20× less memory than original Chronos (vendor) ([HF](https://huggingface.co/amazon/chronos-bolt-tiny)) |
| Chronos-2 (Amazon, 2025-10) | 120 M (also 28 M) | 8192 | Univariate, multivariate, covariates; top of fev-bench at release ([arXiv 2510.15821](https://arxiv.org/abs/2510.15821)) |
| Timer-XL, Sundial (Tsinghua) | — | — | Built into IoTDB AINode |

## Design considerations for a lightweight TSDB
- **Input regularisation.** TSFMs and ARIMA expect regular steps. For unevenly spaced IoT data (62%, [[iot-data-characteristics]]), feed `time_bucket + time-weighted avg + LOCF` ([[time-weighted-aggregation]]) rather than naive averages. Eckner's warnings on resampling bias apply ([[eckner-unevenly-spaced]]).
- **Context from rollups.** A 2048-step context at 1 h resolution is ~85 days. Read it from the 1 h rollup tier, not raw data ([[downsampling-and-rollups]]).
- **Runtime.** A Pi 4/5 can run Chronos-Bolt Tiny/Mini via ONNX Runtime on CPU (feasibility only; latency unmeasured, so benchmark it). TimesFM 2.5 at 200 M params needs ~1 GB in fp32, so it is a cloud-tier option.
- **Interface.** `SELECT * FROM forecast(series => 'dev42.temp', horizon => 48, step => '1h', model => 'ets'|'chronos-bolt-tiny')` returns `(ts, mean, q10, q90)`. Use the same function from SQL, HTTP and an optional SPARQL front-end.
- **Classical first.** ETS/Holt-Winters and seasonal-naive are microseconds per series and often competitive on smooth sensor data. KQL shows a decomposition-based forecaster suffices for most ops use.

## Relevance to a lightweight TSDB
**Adapt.** Keep TritanDB's idea of forecasting as a query operator, but **replace in-engine ARIMA fitting** (slow, per-series tuning, JVM numerical code) with: (1) a built-in ETS/seasonal-naive default, (2) a UDF plug-in point for ONNX TSFMs (Chronos-Bolt), (3) a remote-model hook for cloud deployments (TimesFM via BigQuery/Vertex, or a sidecar like IoTDB's AINode). **Avoid** embedding a Python runtime in the core DB.

## See also
[[unevenly-spaced-time-series]] · [[eckner-unevenly-spaced]] · [[time-weighted-aggregation]] · [[downsampling-and-rollups]] · [[continuous-queries]] · [[apache-iotdb]] · [[time-series-sql-extensions]] · [[query-and-indexing-landscape]]

## References
- IoTDB AINode: https://iotdb.apache.org/UserGuide/latest-Table/AI-capability/AINode_apache.html
- TimesFM: https://github.com/google-research/timesfm
- Chronos-2 technical report: https://arxiv.org/abs/2510.15821
- Chronos-Bolt model card: https://huggingface.co/amazon/chronos-bolt-tiny
- BigQuery AI.FORECAST: https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/bigqueryml-syntax-ai-forecast
- KQL series_decompose_forecast: https://learn.microsoft.com/kusto/query/series-decompose-forecast-function
