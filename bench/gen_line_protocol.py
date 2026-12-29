"""Deterministic weather dataset as InfluxDB line protocol, for side-by-side benchmarks.

    python3 bench/gen_line_protocol.py data.lp 500 3600   # 500 devices x 3600 s x 6 float fields

Each device random-walks 6 fields rounded to 1 or 2 decimals; timestamps are 1 s apart from
2026-12-28T00:00:00Z with 0-19 ms jitter (nanoseconds in the file).
"""
import random, sys
out, devices, points = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
T0 = 20815 * 86400000  # 2026-12-28T00:00:00Z, ms
rnd = random.Random(0x1234)
walk = [[20.0, 50.0, 1000.0, 5.0, 0.0, 300.0] for _ in range(devices)]
names = ["temperature", "humidity", "pressure", "wind", "rain", "solar"]
with open(out, "w") as f:
    for i in range(points):
        for d in range(devices):
            w = walk[d]
            vals = []
            for k in range(6):
                w[k] += (rnd.random() - 0.5) * 0.2
                scale = 10.0 if k % 2 == 0 else 100.0
                vals.append(round(w[k] * scale) / scale)
            ts = T0 + i * 1000 + rnd.randrange(20)
            fields = ",".join(f"{n}={v!r}" for n, v in zip(names, vals))
            f.write(f"weather,device=dev-{d:05d} {fields} {ts * 1000000}\n")
