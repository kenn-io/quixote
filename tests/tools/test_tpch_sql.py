"""DuckDB's unmodified TPC-H Q01-Q22 SQL through Session.sql matches DuckDB's own answers.

The fixture generates SF 0.01 with DuckDB's tpch extension, writes Parquet, and
asks DuckDB for Arrow results over those same files. Quixote reads the Parquet
files and, when enabled, Vortex copies through Session.register. Both must
return the same column names, Arrow types, decimal scales, rows and sort order
(ties may permute and float columns use a tolerance). For SUM over integers
in Q12, Quixote returns int64 where DuckDB returns decimal(38, 0).
"""
from decimal import Decimal
import os
from pathlib import Path
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
TPCH_TABLES = ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")


@pytest.fixture(scope="module")
def tpch_modules():
    pytest.importorskip("pyarrow")
    pytest.importorskip("duckdb")
    pytest.importorskip("quixote")
    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    sys.path.insert(0, str(REPO_ROOT))
    try:
        from benchmarks.tpch.compare import compare_tables
        from benchmarks.tpch.spec import TPCH_SPECS
    finally:
        sys.path.remove(str(REPO_ROOT))
    return compare_tables, TPCH_SPECS


def _duckdb_with_tpch():
    import duckdb

    con = duckdb.connect(":memory:", config={"threads": "2"})
    try:
        con.load_extension("tpch")
    except duckdb.Error:
        con.install_extension("tpch")
        con.load_extension("tpch")
    return con


def _sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


@pytest.fixture(scope="module")
def tpch(tmp_path_factory, tpch_modules):
    import duckdb

    data = tmp_path_factory.mktemp("tpch-sf0.01")
    with _duckdb_with_tpch() as con:
        con.execute("CALL dbgen(sf=0.01)")
        for table in TPCH_TABLES:
            path = _sql_string(data / f"{table}.parquet")
            con.execute(f"COPY {table} TO {path} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)")
        queries = dict(con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
    assert sorted(queries) == list(range(1, 23))
    expected = {}
    with duckdb.connect(":memory:", config={"threads": "2"}) as con:
        for table in TPCH_TABLES:
            con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({_sql_string(data / f'{table}.parquet')})")
        for qid, sql in queries.items():
            expected[qid] = con.sql(sql).to_arrow_table()
    return data, queries, expected


@pytest.fixture
def session():
    import quixote as qe

    with qe.Runtime(cpu_threads=2, io_threads=2, memory_limit="1 GiB") as runtime, \
            qe.Session(runtime, query_memory_limit="512 MiB") as s:
        yield s


def _primary_keys():
    sys.path.insert(0, str(REPO_ROOT))
    try:
        from benchmarks.tpch.spec import TPCH_PRIMARY_KEYS
    finally:
        sys.path.remove(str(REPO_ROOT))
    return TPCH_PRIMARY_KEYS


def _register_tpch(session, data, *, keys=False, source="parquet"):
    declared = _primary_keys() if keys else {}
    for table in TPCH_TABLES:
        session.register(table, data / f"{table}.{source}", primary_key=declared.get(table))


@pytest.fixture(scope="module", params=["parquet", "vortex"] if os.getenv("QUIXOTE_TEST_VORTEX") else ["parquet"])
def tpch_source(request, tpch):
    if request.param == "vortex":
        import quixote as qe

        data, _, _ = tpch
        with qe.Runtime(cpu_threads=2, io_threads=2, memory_limit="1 GiB") as runtime, \
                qe.Session(runtime, query_memory_limit="512 MiB") as writer:
            for table in TPCH_TABLES:
                writer.scan_parquet(data / f"{table}.parquet").write_vortex(data / f"{table}.vortex")
    return request.param


def _check_types(actual, expected, qid):
    import pyarrow as pa

    assert actual.column_names == expected.column_names
    for got, want in zip(actual.schema, expected.schema, strict=True):
        if qid == 12 and want.type == pa.decimal128(38, 0):
            assert got.type == pa.int64(), got
            continue
        assert got.type == want.type, (got, want)


@pytest.mark.parametrize("keys", [False, True], ids=["plain", "declared keys"])
@pytest.mark.parametrize("qid", range(1, 23))
def test_tpch_sql_matches_duckdb(tpch, tpch_modules, tpch_source, session, qid, keys):
    import pyarrow as pa

    compare_tables, specs = tpch_modules
    data, queries, expected = tpch
    _register_tpch(session, data, keys=keys, source=tpch_source)
    actual = pa.table(session.sql(queries[qid]).collect())
    _check_types(actual, expected[qid], qid)
    result = compare_tables(actual, expected[qid], specs[qid])
    assert result.ok, result.error


def test_q17_matches_duckdb_with_qualifying_parts(tpch_modules, session):
    """SF 0.01 Q17 can return NULL; this fixture gives it a non-NULL answer."""
    import duckdb
    import pyarrow as pa

    compare_tables, specs = tpch_modules
    money = pa.decimal128(15, 2)
    part = pa.table({
        "p_partkey": pa.array([1, 2, 3], pa.int64()),
        "p_brand": ["Brand#23", "Brand#23", "Brand#11"],
        "p_container": ["MED BOX", "MED BOX", "MED BOX"],
    })
    lineitem = pa.table({
        "l_partkey": pa.array([1, 1, 1, 2, 2, 3], pa.int64()),
        "l_quantity": pa.array([Decimal(v) for v in ["1", "10", "10", "2", "40", "1"]], money),
        "l_extendedprice": pa.array([Decimal(v) for v in ["70.00", "100.00", "100.00", "3.50", "10.00", "999.00"]], money),
    })
    with _duckdb_with_tpch() as con:
        sql = con.execute("SELECT query FROM tpch_queries() WHERE query_nr = 17").fetchone()[0]
    with duckdb.connect(":memory:") as con:
        con.register("part", part)
        con.register("lineitem", lineitem)
        expected = con.sql(sql).to_arrow_table()
    session.register("part", part)
    session.register("lineitem", lineitem)
    actual = pa.table(session.sql(sql).collect())
    assert expected.column(0)[0].as_py() is not None
    _check_types(actual, expected, 17)
    result = compare_tables(actual, expected, specs[17])
    assert result.ok, result.error


def _group_keys(plan):
    """How many keys each GROUP BY of a plan compares."""
    groups = [stage[len("group ["):] for stage in plan.split(" -> ") if stage.startswith("group [")]
    return [len(group.partition("; ")[0].split(", ")) for group in groups]


def test_declared_keys_shorten_group_by(tpch, session):
    data, queries, _ = tpch
    _register_tpch(session, data)
    plain = {qid: _group_keys(session.sql(queries[qid]).explain())[-1] for qid in (3, 10, 18)}
    assert plain == {3: 3, 10: 7, 18: 5}
    _register_tpch(session, data, keys=True)
    declared = {qid: _group_keys(session.sql(queries[qid]).explain())[-1] for qid in (3, 10, 18)}
    # Q3: the line's order key equals the order's key, which determines its date and priority.
    # Q10: the customer's key determines six columns, one through the nation, so the lines are
    # grouped by their order's customer and the customer and nation are looked up afterwards.
    # Q18: the subquery already grouped the lines by order, and its sums are the only grouping.
    assert declared == {3: 1, 10: 1, 18: 1}
    q10 = session.sql(queries[10]).explain()
    grouping = q10.rindex("group [")
    assert q10.count("(", 0, grouping) - q10.count(")", 0, grouping) == 2


def test_q18_reads_lineitem_once_with_declared_keys(tpch, session):
    # The subquery sums the lines of each order, and the outer query wants the same sums. At this
    # scale the planner joins the customer to the orders before the lines, as it does at SF 100.
    data, queries, _ = tpch

    def scans():
        profile = session.sql(queries[18]).collect(profile=True).profile.to_dict()
        return sum(op["name"] == "ParquetScan" for op in profile["operators"])

    _register_tpch(session, data)
    assert scans() == 4
    _register_tpch(session, data, keys=True)
    assert scans() == 3


def test_q17_reads_lineitem_once_with_declared_keys(tpch, session):
    # The subquery averages the lines of a part, and the outer query already has every line of
    # each part it keeps: a part's key is declared, so no line can meet two parts.
    data, queries, _ = tpch

    def scans():
        profile = session.sql(queries[17]).collect(profile=True).profile.to_dict()
        return sum(op["name"] == "ParquetScan" for op in profile["operators"])

    _register_tpch(session, data)
    assert scans() == 3
    _register_tpch(session, data, keys=True)
    assert scans() == 2


def test_q19_plans_keyed_join(tpch, session):
    data, queries, _ = tpch
    _register_tpch(session, data)
    plan = session.sql(queries[19]).explain()
    assert "cross join" not in plan
    assert "inner join" in plan


def test_q15_scans_shared_cte_once(tpch, session):
    data, queries, _ = tpch
    _register_tpch(session, data)
    profile = session.sql(queries[15]).collect(profile=True).profile.to_dict()
    scans = [op for op in profile["operators"] if op["name"] == "ParquetScan"]
    import pyarrow.parquet as pq

    lineitem_rows = pq.ParquetFile(data / "lineitem.parquet").metadata.num_rows
    assert sum(op["rows_out"] == lineitem_rows for op in scans) == 1, scans
