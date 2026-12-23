"""Deep SQL on a thread with a small stack; the caller checks that this process does not crash."""
import sys
import threading

import pyarrow as pa
import quixote as qe
from runtime_factory import make_runtime

FORMS = {  # name: (SQL of a size, a size that has to run, its answer)
    "add": (lambda n: "SELECT k" + " + 1" * n + " AS x FROM t ORDER BY k LIMIT 1", 150, 151),
    "or": (lambda n: "SELECT count(*) AS x FROM t WHERE " + " OR ".join(f"k = {i}" for i in range(n + 1)), 5000, 3),
    "and": (lambda n: "SELECT count(*) AS x FROM t WHERE " + " AND ".join(f"k <> {i + 3}" for i in range(n + 1)), 900, 2),
    "case": (lambda n: "SELECT max(CASE " + " ".join(f"WHEN k = {i} THEN {i}" for i in range(n + 1)) + " END) AS x FROM t",
             200, 3),
    "parentheses": (lambda n: "SELECT max(" + "(" * n + "k" + ")" * n + ") AS x FROM t", 20, 3),
    "subqueries": (lambda n: "SELECT " + "(SELECT " * n + "7" + ")" * n + " AS x", 10, 7),
    "left join": (lambda n: "SELECT count(*) AS x FROM t a" + "".join(
        f" LEFT JOIN t a{i} ON a.k = a{i}.k" for i in range(min(n, 200))), 40, 3),
    # The planner takes these conditions through every join, and the second turns all of them into inner joins.
    "filtered left join": (lambda n: "SELECT count(*) AS x FROM t a" + "".join(
        f" LEFT JOIN t a{i} ON a.k = a{i}.k" for i in range(min(n, 200))) + " WHERE a.k > 1", 40, 2),
    "opened left join": (lambda n: "SELECT count(*) AS x FROM t a" + "".join(
        f" LEFT JOIN t a{i} ON a{i - 1 if i else ''}.k = a{i}.k" for i in range(min(n, 200))) + f" WHERE a{min(n, 200) - 1}.k > 1", 40, 2),
    "right-deep left join": (lambda n: "SELECT count(*) AS x FROM t a" + "".join(
        f" LEFT JOIN (t a{i}" for i in range(min(n, 200))) + "".join(
        f") ON a{i - 1 if i else ''}.k = a{i}.k AND a{i}.k < 3" for i in reversed(range(min(n, 200)))) + " WHERE a.k > 1", 15, 2),
    "fused": (lambda n: "WITH c0 AS (SELECT k FROM t)" + "".join(
        f", c{i + 1} AS (SELECT k + 1 AS k FROM c{i})" for i in range(n)) + f" SELECT max(k) AS x FROM c{n}", 1500, 1503),
}
SIZES = (5, 20, 30, 45, 90, 128, 200, 400, 1000, 2000)


def run(query):
    for name, (sql, works, answer) in FORMS.items():
        for size in SIZES:
            try:
                query(sql(size))
            except Exception as error:
                assert "deep" in str(error) or "depth" in str(error), f"{name} {size}: {error}"
        assert query(sql(works)) == answer, name


def on_a_small_stack(work, kib):
    failure = []

    def target():
        try:
            work()
        except BaseException as error:
            failure.append(error)

    threading.stack_size(kib * 1024)
    thread = threading.Thread(target=target)
    thread.start()
    thread.join()
    threading.stack_size(0)
    if failure:
        raise failure[0]


table = pa.table({"k": [1, 2, 3]})
if sys.argv[1] == "session":
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", table)

        def query(sql):
            planned = session.sql(sql)
            planned.explain()
            return pa.table(planned.collect())["x"][0].as_py()

        on_a_small_stack(lambda: run(query), int(sys.argv[2]))
else:
    import quixote.adbc

    with quixote.adbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as connection, connection.cursor() as cursor:
        cursor.adbc_ingest("t", table, mode="create")

        def query(sql):
            cursor.execute(sql)
            return cursor.fetchone()[0]

        on_a_small_stack(lambda: run(query), int(sys.argv[2]))
print("done")
