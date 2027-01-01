# Compares each PromQL expression between the copies of host-cum and host-delta (bench/otel/run.sh).
import json, sys, urllib.request, urllib.parse, time
base = "http://127.0.0.1:18086/api/v1/"
def q(expr, t):
    u = base + "query?" + urllib.parse.urlencode({"query": expr, "time": t})
    return json.load(urllib.request.urlopen(u))["data"]["result"]
# the data's time span
end = time.time() - 5
for expr in sys.argv[1:]:
    worst = 0.0
    n = 0
    for k in range(6):
        t = end - 5 - 8 * k
        by = {}
        for s in q(expr, t):
            m = s["metric"]
            key = tuple(sorted((a, b) for a, b in m.items() if a not in ("job", "__temporality__")))
            by.setdefault(key, {})[m.get("job")] = float(s["value"][1])
        for key, v in by.items():
            if "host-cum" in v and "host-delta" in v:
                a, b = v["host-cum"], v["host-delta"]
                rel = abs(a - b) / max(abs(a), abs(b), 1e-9)
                worst = max(worst, rel); n += 1
                if k == 0 and len(by) <= 6:
                    print(f"  {dict(key)}: cum {a:.4g} delta {b:.4g}")
    print(f"{expr}: {n} pairs, worst relative difference {worst:.3%}")

# SQL histogram aggregates per minute over the native (exponential) histogram: both copies come
# from the same points, so they must agree exactly.
sql = ("SELECT time_bucket(INTERVAL '1 minute', time) AS m, job, histogram_count(value) AS c, "
       "histogram_sum(value) AS s, histogram_quantile(0.9, value) AS p90 "
       "FROM otelcol_processor_batch_batch_send_size GROUP BY m, job")
rows = json.load(urllib.request.urlopen(base + "sql?" + urllib.parse.urlencode({"q": sql})))
by = {}
for r in rows:
    by.setdefault(r["m"], {})[r["job"]] = (r["c"], r["s"], r["p90"])
pairs = [v for v in by.values() if len(v) == 2]
differ = [m for m, v in by.items() if len(v) == 2 and v["host-cum"] != v["host-delta"]]
print(f"SQL histogram_count/sum/quantile per minute: {len(pairs)} minutes, {len(differ)} differ"
      + (f" ({sorted(differ)[:5]})" if differ else ""))
