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
