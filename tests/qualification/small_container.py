# SPDX-License-Identifier: MIT
"""small_container.py SECONDS: several clients at once, with all limits at their defaults.

Run it inside a limit of the system, such as a container of 512 MiB. A process that takes much more memory than Quixote
counts is killed there, which no other test can notice. Queries may be refused, but nearly all have to work.
"""
import random
import sys
import threading
import time
from pathlib import Path

import quixote as qe

CLIENTS = 5
# With about how many bytes a query needs for each row.
QUERIES = [
    ("SELECT i * 7919 % 1000003 AS k, i AS v, i * 3 AS w FROM range({rows}) AS t(i) ORDER BY k LIMIT 1000000", 55),
    ("SELECT i * 7919 % {rows} AS k, count(*) AS n, max('text ' || i) AS s FROM range({rows}) AS t(i) GROUP BY 1 ORDER BY 1 LIMIT 1000", 130),
    ("SELECT count(*) AS n, sum(a.i) AS s FROM range({rows}) AS a(i) JOIN range({rows}) AS b(j) ON a.i * 3 = b.j", 45),
]


def resident_mib():
    status = Path("/proc/self/status").read_text()
    return int(status.split("VmRSS:")[1].split()[0]) >> 10


def main():
    end = time.monotonic() + float(sys.argv[1])
    done, refused, errors = [], [], []
    with qe.Runtime() as runtime, qe.Session(runtime) as session:

        def client(seed):
            choose = random.Random(seed)
            try:
                while time.monotonic() < end:
                    sql, row_bytes = choose.choice(QUERIES)
                    rows = int(session.query_memory_limit / row_bytes * choose.uniform(0.3, 0.8))
                    try:
                        session.sql(sql.format(rows=rows)).collect()
                        done.append(rows)
                    except qe.ResourceLimitError:
                        refused.append(rows)
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=client, args=(seed,)) for seed in range(CLIENTS)]
        for thread in threads:
            thread.start()
        most = 0
        while any(thread.is_alive() for thread in threads):
            most = max(most, resident_mib())
            time.sleep(0.05)
        used = runtime.stats()["peak_working_bytes"] >> 20
        print(f"memory_limit {runtime.memory_limit >> 20} MiB: {len(done)} queries, {len(refused)} refused, "
              f"at most {most} MiB in use, of which queries had {used} MiB")
    if errors:
        raise errors[0]
    assert len(done) > 100 and len(refused) < len(done) / 20


if __name__ == "__main__":
    main()
