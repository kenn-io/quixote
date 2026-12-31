"""A query over Parquet that needs one field of a struct reads that field and nothing else of the struct, and leaves out row groups by
its bounds. The answers are in tests/sql/expressions/fields_of_structs.test, and what files can say about fields is in
tests/native/parquet_levels_test.cc."""
import os
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

pytestmark = pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")

ROWS, GROUP = 10_000, 1000
SHOP = pa.struct([("size", pa.int64()), ("note", pa.string()), ("at", pa.struct([("x", pa.float64()), ("tags", pa.list_(pa.string()))]))])


def shop(i):
    if i % 11 == 0:
        return None
    at = None if i % 7 == 0 else {"x": i / 4, "tags": [f"tag {i}", None][: i % 3]}
    return {"size": None if i % 5 == 0 else i // 100, "note": f"{i * 2654435761 % 2**32:x} nobody asks for this" * 4, "at": at}


@pytest.fixture(scope="module")
def shops():
    return pa.table({"id": range(ROWS), "shop": pa.array([shop(i) for i in range(ROWS)], SHOP)})


@pytest.fixture(scope="module")
def path(shops, tmp_path_factory):
    path = tmp_path_factory.mktemp("shops") / "shops.parquet"
    pq.write_table(shops, path, row_group_size=GROUP, compression="none", use_dictionary=False, write_page_index=True, data_page_size=1000)
    return path


@pytest.fixture
def session():
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as opened:
        yield opened


def ask(session, sql):
    result = session.sql(sql).collect(profile=True)
    scans = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
    return pa.table(result).to_pylist(), sum(op["io_bytes"] for op in scans), sum(op["row_groups_pruned"] for op in scans)


def stored(path, *names):
    """The bytes of the columns in the file whose names begin with one of these."""
    footer = pq.ParquetFile(path).metadata
    chunks = [footer.row_group(g).column(c) for g in range(footer.num_row_groups) for c in range(footer.num_columns)]
    return sum(c.total_compressed_size for c in chunks if c.path_in_schema.startswith(names))


def test_only_the_field_is_read(session, path):
    size, everything = stored(path, "shop.size"), stored(path, "shop")
    assert size < everything / 5
    sizes = [s["size"] for i in range(ROWS) if (s := shop(i)) and s["size"] is not None]
    for sql in ["SELECT sum(shop.size) AS s FROM '{}'", "SELECT sum(shop.size) AS s FROM (SELECT * FROM '{}') v WHERE shop.size IS NOT NULL",
                "SELECT s FROM (SELECT sum(shop.size) AS s FROM '{}' GROUP BY shop.size IS NULL) g WHERE s IS NOT NULL"]:
        rows, read, _ = ask(session, sql.format(path))
        assert rows == [{"s": sum(sizes)}]
        assert read < size * 1.2, sql
    rows, read, _ = ask(session, f"SELECT shop.at.tags AS tags FROM '{path}' ORDER BY id")
    assert [r["tags"] for r in rows] == [(s and s["at"] or {}).get("tags") for s in map(shop, range(ROWS))]
    assert read < stored(path, "shop.at.tags", "id") * 1.2


STEPS = {
    "a join": "SELECT sum(v.shop.size) AS s FROM '{0}' v JOIN (SELECT id FROM '{0}') r ON v.id = r.id",
    "the condition of a join": "SELECT count(*) AS s FROM '{0}' v JOIN (SELECT id FROM '{0}') r ON v.id = r.id AND v.shop.size + r.id > 5000",
    "an outer join": "SELECT sum(v.shop.size) AS s FROM (SELECT id FROM '{0}') r LEFT JOIN '{0}' v ON v.id = r.id",
    "the key of a join": "SELECT count(*) AS s FROM (SELECT * FROM '{0}' ORDER BY id LIMIT 9000) v JOIN (SELECT 42 AS k) r ON v.shop.size = r.k",
    "a semi join": "SELECT sum(shop.size) AS s FROM (SELECT * FROM '{0}' v WHERE EXISTS (SELECT 1 FROM '{0}' r WHERE r.id = v.id + 1)) w",
    "a window": "SELECT sum(shop.size) AS s FROM (SELECT *, row_number() OVER (PARTITION BY id % 7 ORDER BY id) AS n FROM '{0}') w WHERE n < 900",
    "a window that reads it": "SELECT sum(before) AS s FROM (SELECT lag(shop.size) OVER (PARTITION BY id % 7 ORDER BY id) AS before FROM '{0}') w",
    "a sort and a limit": "SELECT sum(shop.size) AS s FROM (SELECT * FROM '{0}' ORDER BY id DESC LIMIT 5000) v",
    "a UNION ALL": "SELECT sum(shop.size) AS s FROM (SELECT * FROM '{0}' UNION ALL SELECT * FROM '{0}' UNION ALL SELECT NULL, NULL) v",
    "an unnest": "SELECT sum(v.shop.size) AS s FROM '{0}' v, unnest([1, 2]) AS u(e)",
    "a shared part": "WITH v AS (SELECT * FROM '{0}' ORDER BY id LIMIT 9000) SELECT sum(a.shop.size) AS s FROM v a JOIN v b ON a.id = b.id WHERE b.shop.at.x > 9",
    "several of them": "SELECT max(w.shop.at.x) AS s FROM (SELECT v.*, row_number() OVER (ORDER BY v.id) AS n FROM '{0}' v JOIN '{0}' r ON v.id = r.id) w",
}


@pytest.mark.parametrize("step", STEPS)
def test_fields_are_taken_out_below_other_steps(session, path, shops, step):
    rows, read, _ = ask(session, STEPS[step].format(path))
    session.register("t", shops)
    in_memory = [r for r in pa.table(session.sql(STEPS[step].replace("'{0}'", "t")).collect()).to_pylist()]
    assert rows == in_memory and rows[0]["s"]
    # At most twice the columns that the query names, and none of the texts and lists.
    assert read < 2.2 * stored(path, "id", "shop.size", "shop.at.x") < stored(path, "shop") / 2


def test_a_view_over_files_with_whole_structs(session, path, shops, tmp_path):
    later = tmp_path / "later.parquet"
    pq.write_table(shops, later, row_group_size=GROUP)
    session.execute(f"CREATE VIEW visits AS SELECT * FROM '{path}' UNION ALL SELECT * FROM '{later}'")
    expected = [r for r in shops.slice(4200, 100).to_pylist() if r["shop"] and r["shop"]["size"] == 42 for _ in range(2)]
    for columns, of in [("*", lambda r: r), ("shop", lambda r: {"shop": r["shop"]}), ("id, shop.note AS note", lambda r: {"id": r["id"], "note": r["shop"]["note"]})]:
        rows, read, pruned = ask(session, f"SELECT {columns} FROM visits WHERE shop.size = 42 ORDER BY id")
        assert rows == [of(r) for r in expected] and pruned == 2 * 9, columns
        assert read < stored(path, "shop") / 2
    # A field that nobody tests is taken out of the struct, which is read once.
    read = ask(session, "SELECT shop, shop.note AS note FROM visits")[1]
    assert read < 2.2 * stored(path, "shop")


def test_a_view_over_many_files_stays_one_step(session, path):
    # With a step for each branch above the one before, 200 branches took seconds.
    union = " UNION ALL ".join([f"SELECT * FROM '{path}'"] * 20)
    steps = {column: session.sql(f"SELECT sum({column}) AS s FROM ({union}) v").collect(profile=True).profile.operators for column in ("id", "shop.size")}
    assert [op["name"] for op in steps["shop.size"]] == [op["name"] for op in steps["id"]]
    rows, _, pruned = ask(session, f"SELECT count(*) AS n FROM ({union}) v WHERE shop.size = 42")
    assert rows == [{"n": 20 * sum(1 for i in range(4200, 4300) if i % 11 and i % 5)}] and pruned == 20 * 9


def test_an_asof_join(session, path):
    before = session.sql(f"SELECT id + 1 AS at, shop AS last FROM '{path}'")
    joined = session.sql(f"SELECT id AS at, shop FROM '{path}'").asof_join(before, on="at")
    result = joined.select("at", qe.col("last").struct_field("size").alias("last"), qe.col("shop").struct_field("size").alias("size")).collect(profile=True)
    rows = sorted(pa.table(result).to_pylist(), key=lambda row: row["at"])
    sizes = [s and s["size"] for s in map(shop, range(ROWS))]
    assert rows == [{"at": i, "last": sizes[i - 1] if i else None, "size": sizes[i]} for i in range(ROWS)]
    assert sum(op["io_bytes"] for op in result.profile.operators if op["name"] == "ParquetScan") < 2.2 * stored(path, "id", "shop.size")


def test_bounds_of_a_field_leave_out_row_groups(session, path, shops):
    for condition, pruned, first in [("shop.size = 42", 9, 4200), ("shop.at.x BETWEEN 2400 AND 2499", 9, 9600), ("shop.size > 100", 10, ROWS)]:
        rows, _, left_out = ask(session, f"SELECT id FROM '{path}' WHERE {condition} ORDER BY id")
        assert left_out == pruned, condition
        assert (rows[0]["id"] in range(first, first + 3)) if rows else first == ROWS
    # Beside another condition, and with the whole struct in the answer.
    rows, read, left_out = ask(session, f"SELECT * FROM '{path}' WHERE id % 2 = 1 AND shop.size = 42 ORDER BY id")
    expected = [r for r in shops.slice(4200, 100).to_pylist() if r["id"] % 2 and r["shop"] and r["shop"]["size"] == 42]
    assert rows == expected and left_out == 9
    assert read < (stored(path, "shop") + stored(path, "id")) / 5
    assert ask(session, f"SELECT count(*) AS n FROM '{path}' WHERE shop.size IS NULL AND id < 1000")[0] == [
        {"n": sum(1 for i in range(1000) if i % 11 == 0 or i % 5 == 0)}]


def test_pages_of_a_field_are_skipped_too(session, tmp_path):
    path, rows = tmp_path / "pages.parquet", 200_000
    size, item = pa.array(range(rows)), pa.array([i * 7919 % 100_003 for i in range(rows)])
    pq.write_table(pa.table({"shop": pa.StructArray.from_arrays([size, item], ["size", "item"])}), path, compression="none", use_dictionary=False,
                   write_page_index=True, data_page_size=8000)
    answer, read, _ = ask(session, f"SELECT count(*) AS n, sum(shop.item) AS s FROM '{path}' WHERE shop.size BETWEEN 70000 AND 70009")
    assert answer == [{"n": 10, "s": sum(i * 7919 % 100_003 for i in range(70_000, 70_010))}]
    assert read < stored(path, "shop") / 10


def test_the_whole_struct_is_not_read_twice(session, path):
    everything = ask(session, f"SELECT shop FROM '{path}'")[1]
    for sql in ["SELECT shop, shop.note AS note FROM '{}'", "SELECT shop, shop.note AS note FROM '{}' ORDER BY id",
                "SELECT shop, shop.note AS note FROM '{0}' JOIN (SELECT id AS i FROM '{0}') r ON id = i"]:
        rows, read, _ = ask(session, sql.format(path))
        assert len(rows) == ROWS and all(r["note"] == (r["shop"] and r["shop"]["note"]) for r in rows)
        assert read < everything * 1.1 + 2 * stored(path, "id"), sql
    # The same for a struct inside of it.
    rows, read, _ = ask(session, f"SELECT shop.at AS place, shop.at.tags AS tags, shop.at.x AS x FROM '{path}'")
    assert len(rows) == ROWS and all((r["tags"], r["x"]) == ((r["place"]["tags"], r["place"]["x"]) if r["place"] else (None, None)) for r in rows)
    assert read < stored(path, "shop.at") * 1.1
    # Nobody asks for the struct outside, so only the field is read.
    assert ask(session, f"SELECT count(note) AS n FROM (SELECT shop, shop.size AS note FROM '{path}' ORDER BY id LIMIT 9000) v")[1] < everything / 2


def test_a_condition_above_several_files(session, path, shops, tmp_path):
    # The condition moves into the branches, and there the bounds of the field count.
    later = tmp_path / "later.parquet"
    pq.write_table(shops, later, row_group_size=GROUP)
    union = " UNION ALL ".join(f"SELECT id, shop.size AS size, shop.at.x AS x FROM '{p}'" for p in (path, later))
    for condition, first, last in [("size = 42", 4200, 4300), ("x BETWEEN 1050 AND 1074.75", 4200, 4300), ("size = 42 AND id % 2 = 0", 4200, 4300)]:
        rows, _, pruned = ask(session, f"SELECT id, size, x FROM ({union}) v WHERE {condition} ORDER BY id")
        in_memory = session.from_arrow(shops).select("id", qe.col("shop").struct_field("size").alias("size"), qe.col("shop").struct_field("at").struct_field("x").alias("x"))
        session.register("once", in_memory)
        expected = pa.table(session.sql(f"SELECT id, size, x FROM (SELECT * FROM once UNION ALL SELECT * FROM once) v WHERE {condition} ORDER BY id").collect()).to_pylist()
        assert rows == expected and rows and all(first <= row["id"] < last for row in rows)
        assert pruned == 2 * 9, condition


def test_a_query_united_with_itself(session, path):
    sizes = session.sql(f"SELECT shop.size AS size FROM '{path}' WHERE shop.size = 42")
    for _ in range(5):
        sizes = sizes.union_all(sizes)
    assert pa.table(sizes.collect())["size"].to_pylist() == [42] * 32 * sum(1 for i in range(4200, 4300) if i % 11 and i % 5)


def test_the_first_rows_by_a_field(session, path, shops):
    rows, read, _ = ask(session, f"SELECT * FROM '{path}' ORDER BY shop.at.x DESC NULLS LAST LIMIT 3")
    assert rows == shops.take([i for i in range(9990, ROWS) if i % 11 and i % 7][:-4:-1]).to_pylist()
    assert read < stored(path, "shop") / 2


def test_a_condition_on_a_group_reaches_the_file(session, tmp_path):
    path, rows = tmp_path / "groups.parquet", 100_000  # With fewer rows, nobody looks for a better plan.
    pq.write_table(pa.table({"shop": pa.StructArray.from_arrays([pa.array([i // 1000 for i in range(rows)])], ["size"])}), path, row_group_size=10_000)
    sql = f"SELECT * FROM (SELECT shop.size AS size, count(*) AS n FROM '{path}' GROUP BY shop.size) g WHERE size = 42"
    answer, _, pruned = ask(session, sql)
    assert answer == [{"size": 42, "n": 1000}] and pruned == 9


def test_files_that_say_different_things_about_nulls(session, tmp_path):
    # Below a struct that is never NULL, the levels of the same field have other values.
    kinds = [pa.schema([pa.field("s", pa.struct([pa.field("a", pa.int64(), nullable=field)]), nullable=struct)]) for struct in (True, False) for field in (True, False)]
    values = [[{"a": 1}, None, {"a": None}], [{"a": 2}, None, {"a": 3}], [{"a": 4}, {"a": None}, {"a": 5}], [{"a": 6}, {"a": 7}, {"a": 8}]]
    paths = []
    for i, (kind, rows) in enumerate(zip(kinds, values)):
        paths.append(tmp_path / f"{i}.parquet")
        pq.write_table(pa.Table.from_pylist([{"s": s} for s in rows], schema=kind), paths[-1])
    field = qe.col("s").struct_field("a").alias("a")
    expected = [s and s["a"] for rows in values for s in rows]
    for order in (1, -1):
        scan = session.scan_parquet(paths[::order]).select(field)
        assert sorted(pa.table(scan.collect())["a"].to_pylist(), key=str) == sorted(expected, key=str)
    assert pa.table(session.scan_parquet(paths).filter(qe.col("s").struct_field("a").is_null()).collect()).num_rows == expected.count(None)


@pytest.mark.parametrize("writer", ["arrow", "duckdb", "quixote"])
def test_nulls_of_the_struct_count_as_nulls_of_the_field(session, tmp_path, writer):
    # Field a is never NULL itself, and b is once. The footer counts the rows in which the struct is NULL for both, so an answer
    # from the footer alone is right too.
    path = tmp_path / "nulls.parquet"
    kind = pa.struct([pa.field("a", pa.int64(), nullable=writer == "duckdb"), pa.field("b", pa.int64())])
    rows = [{"a": i, "b": None if i == 1 else i} if i % 5 < 3 else None for i in range(100)]
    table = pa.table({"id": range(100), "s": pa.array(rows, kind)})
    if writer == "arrow":
        pq.write_table(table, path, row_group_size=10)
    elif writer == "duckdb":
        with duckdb.connect() as db:
            db.register("source_rows", table)
            db.sql(f"COPY source_rows TO '{path}' (FORMAT parquet)")
    else:
        session.from_arrow(table).sink_parquet(path, row_group_rows=10, page_rows=5)
    rows, read, _ = ask(session, f"SELECT count(*) AS n, count(s) AS s, count(s.a) AS a, count(s.b) AS b, min(s.a) AS low, max(s.b) AS high FROM '{path}'")
    assert rows == [{"n": 100, "s": 60, "a": 60, "b": 59, "low": 0, "high": 97}]
    rows, read, _ = ask(session, f"SELECT count(s.a) AS a, count(s.b) AS b FROM '{path}'")
    assert rows == [{"a": 60, "b": 59}] and read == 0
    for condition, count in [("s.a IS NULL", 40), ("s.b IS NULL", 41), ("s.a IS NOT NULL", 60), ("s.a >= 0", 60), ("s.a IS DISTINCT FROM 2", 99), ("NOT s.b < 50", 30)]:
        assert ask(session, f"SELECT count(*) AS n FROM '{path}' WHERE {condition}")[0] == [{"n": count}], condition
    assert ask(session, f"SELECT id FROM '{path}' ORDER BY s.a NULLS FIRST, id LIMIT 3")[0] == [{"id": 3}, {"id": 4}, {"id": 8}]


def test_a_column_with_the_name_of_the_field(session, tmp_path):
    path = tmp_path / "names.parquet"
    pq.write_table(pa.table({"s.a": [1, 2], "s": [{"a": 10}, {"a": 20}]}), path)
    sql = f"""SELECT "s.a" AS other, s.a AS a FROM '{path}' WHERE s.a = 20"""
    assert ask(session, sql)[0] == [{"other": 2, "a": 20}]
    joined = f"""SELECT x."s.a" AS other, y.s.a AS a FROM '{path}' x JOIN '{path}' y ON x."s.a" * 10 = y.s.a ORDER BY a"""
    assert ask(session, joined)[0] == [{"other": 1, "a": 10}, {"other": 2, "a": 20}]
