# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "datafusion==56.0.0",
#   "pyarrow==26.0.0",
# ]
# ///
"""DataFusion's Python package with nothing of ours: run each query once, then time it.

`bench_client.py --plain` starts this program when a script of ours is slower than
DataFusion's own client. If this takes as long as our script, the script is not the
cause. So it must import nothing from this repository. It does not check answers.
"""
import json
import sys
import time

import datafusion

job = json.load(sys.stdin)
ctx = datafusion.SessionContext(datafusion.SessionConfig().with_target_partitions(job["threads"]))
for name, value in job["options"].items():
    ctx.sql(f"SET {name} = {value}").collect()
for name, path in job["tables"].items():
    ctx.register_parquet(name, path)
samples = {}
for query, sql in job["queries"].items():
    samples[query] = []
    for _ in range(1 + job["runs"]):
        started = time.perf_counter()
        ctx.sql(sql).collect()
        samples[query].append((time.perf_counter() - started) * 1000.0)
json.dump({"version": datafusion.__version__, "samples_ms": {query: ms[1:] for query, ms in samples.items()}}, sys.stdout)
