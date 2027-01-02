"""Deep SQL on a thread with a small stack; the caller checks that this process does not crash."""
import importlib.util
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
    # Deep parts of a step that changes in each round and of one that does not, and recursions in each other's steps
    # and in a row.
    "step": (lambda n: "WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM " + "(SELECT k FROM " * n + "r"
             + ") s WHERE k < 3" * n + ") SELECT max(k) AS x FROM r", 10, 3),
    "kept part of a step": (lambda n: "WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT r.k + 1 FROM r JOIN (SELECT a.k FROM t a" + "".join(
        f" JOIN t a{i} ON a.k = a{i}.k" for i in range(min(n, 100))) + ") j ON j.k = r.k WHERE r.k < 3) SELECT max(k) AS x FROM r", 40, 3),
    "recursions in steps": (lambda n: "SELECT * FROM (" + "".join(
        f"WITH RECURSIVE r{i}(k) AS (SELECT 1 UNION SELECT k + 1 FROM r{i} WHERE k < 3 AND k < (" for i in range(min(n, 30))) + "SELECT 4"
        + "".join(f")) SELECT max(k) + 1 AS x FROM r{i}" for i in reversed(range(min(n, 30)))) + ") q", 5, 4),
    "recursions in a row": (lambda n: "WITH RECURSIVE r0(k) AS (SELECT 1 UNION SELECT k + 1 FROM r0 WHERE k < 3)" + "".join(
        f", r{i}(k) AS (SELECT k FROM r{i - 1} UNION SELECT k + 1 FROM r{i} WHERE k < 3)" for i in range(1, min(n, 100)))
        + f" SELECT max(k) AS x FROM r{min(n, 100) - 1}", 15, 3),
    "fused": (lambda n: "WITH c0 AS (SELECT k FROM t)" + "".join(
        f", c{i + 1} AS (SELECT k + 1 AS k FROM c{i})" for i in range(n)) + f" SELECT max(k) AS x FROM c{n}", 1500, 1503),
}


def run(query):
    # tests/native/stack_depth_test.cc tries many sizes of many more forms. Here the frames of Python and of the module
    # are on the stack as well.
    for name, (sql, works, answer) in FORMS.items():
        assert query(sql(works)) == answer, name
    for name in "add", "subqueries":
        failed = False
        for size in 200, 400, 900, 2000:
            try:
                query(FORMS[name][0](size))
            except Exception as error:
                assert "deep" in str(error) or "depth" in str(error), f"{name} {size}: {error}"
                failed = True
        assert failed, name


def on_a_small_stack(work):
    failure = []

    def target():
        try:
            work()
        except BaseException as error:
            failure.append(error)

    # What macOS gives a thread that a program starts. Windows gives 1 MiB.
    threading.stack_size(512 * 1024)
    thread = threading.Thread(target=target)
    thread.start()
    thread.join()
    threading.stack_size(0)
    if failure:
        raise failure[0]


table = pa.table({"k": [1, 2, 3]})
print("session", flush=True)
with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
    session.register("t", table)

    def planned(sql):
        query = session.sql(sql)
        query.explain()
        return pa.table(query.collect())["x"][0].as_py()

    on_a_small_stack(lambda: run(planned))

if importlib.util.find_spec("adbc_driver_manager"):
    import quixote.adbc

    print("adbc", flush=True)
    with quixote.adbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as connection, connection.cursor() as cursor:
        cursor.adbc_ingest("t", table, mode="create")

        def fetched(sql):
            cursor.execute(sql)
            return cursor.fetchone()[0]

        on_a_small_stack(lambda: run(fetched))
print("done")
