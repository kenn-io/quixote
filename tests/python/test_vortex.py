import datetime
import errno
import os
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

requires_vortex = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_VORTEX"),
                                     reason="requires the optional Vortex component")


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1, memory_limit="256 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="64 MiB") as session:
            yield session


def sample():
    rows = 1001
    return pa.table({
        "id": pa.array(range(rows), pa.int64()),
        "price": pa.array([None if i % 10 == 0 else i / 4 for i in range(rows)], pa.float64()),
        "name": pa.array([None if i % 10 == 0 else f"n{i}" for i in range(rows)], pa.utf8()),
        "day": pa.array([None if i % 10 == 0 else datetime.date(2020, 1, 1) + datetime.timedelta(days=i)
                         for i in range(rows)], pa.date32()),
        "amount": pa.array([None if i % 10 == 0 else Decimal(i).scaleb(-2) for i in range(rows)],
                           pa.decimal128(12, 2)),
    })


@requires_vortex
def test_round_trip_pyarrow_table(session, tmp_path):
    source = sample()
    path = tmp_path / "sample.vortex"
    assert session.from_arrow(source).write_vortex(path) is None
    result = pa.table(session.scan_vortex(path).collect())
    assert result.schema.names == source.schema.names
    assert result.equals(source.cast(result.schema))
    assert result.column("name")[7].as_py() == "n7"
    assert result.column("price")[0].as_py() is None


@requires_vortex
def test_columns_and_filter(session, tmp_path):
    path = tmp_path / "sample.vortex"
    session.from_arrow(sample()).write_vortex(str(path))
    query = session.scan_vortex(path, columns=["price", "id"])
    assert [field.name for field in query.schema.fields] == ["price", "id"]
    result = pa.table(query.filter(qe.col("id") < 4).select(qe.col("id")).collect())
    assert result.column("id").to_pylist() == [0, 1, 2, 3]


@requires_vortex
def test_string_view_predicates(session, tmp_path):
    paths = [tmp_path / "a.vortex", tmp_path / "b.vortex"]
    data = pa.table({
        "id": range(9),
        "s": [None, "", "é%", "é_", "a_long_needle", "123456789012", "aXlongYneedle",
              "special and requests", "requests before special"],
        "tag": ["a", "b", "b", "a", None, "a", "a", "a", "b"],
    })
    for path, part in zip(paths, [data.slice(0, 4), data.slice(4)]):
        session.from_arrow(part).write_vortex(path)
    session.register("strings", paths)

    def rows(predicate):
        query = session.sql(f"SELECT id, s FROM strings WHERE {predicate} ORDER BY id")
        with query.stream(max_contexts=2) as stream:
            return pa.table(stream).to_pydict()

    assert rows("s LIKE '_!%' ESCAPE '!' OR s LIKE '_!_' ESCAPE '!'") == {
        "id": [2, 3], "s": ["é%", "é_"],
    }
    assert rows("s IS NULL OR (s LIKE 'a_long_needle' AND tag IS NOT NULL)") == {
        "id": [0, 6], "s": [None, "aXlongYneedle"],
    }
    assert rows("NOT (s LIKE '%special%requests%' OR tag IN ('a', NULL))")["id"] == []
    assert rows("s NOT LIKE '%special%requests%' AND (s LIKE '%special%' OR s = '')") == {
        "id": [1, 8], "s": ["", "requests before special"],
    }
    assert rows("s LIKE '%needle%' AND tag IS NULL")["id"] == [4]
    assert rows("s LIKE '%needle%' AND id >= 5")["id"] == [6]

    lengths = session.sql("""
        SELECT id, OCTET_LENGTH(s) AS n FROM strings
        WHERE s IS NULL OR s NOT LIKE '%needle%' ORDER BY id
    """)
    assert pa.table(lengths.collect())["n"].to_pylist() == [None, 0, 3, 3, 12, 20, 23]
    mixed = session.sql("""
        SELECT s, OCTET_LENGTH(s) AS n FROM strings WHERE s LIKE 'é%' ORDER BY id
    """)
    assert pa.table(mixed.collect()).to_pydict() == {"s": ["é%", "é_"], "n": [3, 3]}


@requires_vortex
def test_aggregates_of_lengths_beside_the_text(session, tmp_path):
    path = tmp_path / "lengths.vortex"
    # The byte length of "é" is not its number of characters, and the longest text does not sort last.
    session.from_arrow(pa.table({
        "id": range(8), "g": [0, 1] * 4,
        "s": ["pear", "é", "fig", None, "apple pie", "", "zoo", "ébène"],
    })).write_vortex(path)
    session.register("t", path)
    result = session.sql("""
        SELECT g, list(octet_length(s) ORDER BY s) AS l, arg_max(octet_length(s), s) AS a,
               first(octet_length(s) ORDER BY s DESC NULLS LAST) AS f, median(octet_length(s)) AS m,
               covar_pop(octet_length(s), id) FILTER (WHERE s LIKE '%e%') AS c
        FROM t WHERE s <> 'fig' GROUP BY g ORDER BY g
    """)
    assert pa.table(result.collect()).to_pydict() == {
        "g": [0, 1], "l": [[9, 4, 3], [0, 2, 7]], "a": [3, 7], "f": [3, 7], "m": [4.0, 2.0],
        "c": [pytest.approx(5.0), 0.0],
    }
    result = session.sql("""
        SELECT median(octet_length(s)) AS m, arg_max(octet_length(s), id) AS a,
               corr(octet_length(s), octet_length(s)) AS c FROM t WHERE s <> 'fig'
    """)
    assert pa.table(result.collect()).to_pydict() == {"m": [3.5], "a": [7], "c": [pytest.approx(1.0)]}


@requires_vortex
def test_dense_filtered_batches_outlive_scan(tmp_path):
    files = [tmp_path / "a.vortex", tmp_path / "b.vortex"]
    with make_runtime(cpu_threads=2, io_threads=1, memory_limit="16 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="1 MiB") as session:
            for start, path in zip((0, 8), files):
                session.from_arrow(pa.table({
                    "id": range(start, start + 8),
                    "flag": ["F", "A", None, "X", "N", "", "A", "R"],
                    "price": pa.array([Decimal(i) if i else None for i in range(start, start + 8)],
                                      pa.decimal128(15, 2)),
                })).write_vortex(path)
            session.register("items", files)
            # The first file has a gap. Every row passes in the second.
            query = session.sql("SELECT flag, price, id FROM items WHERE id % 16 <> 3")
            with query.stream(max_contexts=1) as stream:
                batches = [pa.record_batch(batch) for batch in stream]
            assert [batch.num_rows for batch in batches] == [7, 8]
            assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
            assert runtime.stats()["held_bytes"] > 0
    ids = [0, 1, 2, *range(4, 16)]
    assert pa.Table.from_batches(batches).to_pydict() == {
        "id": ids,
        "flag": ["F", "A", None, "N", "", "A", "R", "F", "A", None, "X", "N", "", "A", "R"],
        "price": [None] + [Decimal(i) for i in ids[1:]],
    }
    del batches
    assert runtime.stats()["held_bytes"] == 0


@requires_vortex
def test_partial_pushdown_preserves_nulls_and_counts(session, tmp_path):
    first, second = tmp_path / "first.vortex", tmp_path / "second.vortex"
    session.from_arrow(pa.table({"id": [0, 1, 2], "phrase": ["", "x", None],
                                 "url": ["match", "match", "match"]})).write_vortex(first)
    session.from_arrow(pa.table({"id": [3, 4, 5], "phrase": ["y", "z", "w"],
                                 "url": [None, "no", "a match"]})).write_vortex(second)
    session.register("hits", [first, second])
    result = session.sql("""
        SELECT id FROM hits WHERE url LIKE '%match%' AND phrase <> ''
    """).collect(profile=True)
    assert pa.table(result)["id"].to_pylist() == [1, 5]
    assert sum(span["rows"] for span in result.profile.spans if span["name"] == "VortexScan.PushedRead") == 4
    filtered, = [op for op in result.profile.operators if op["name"] == "Filter"]
    assert (filtered["rows_in"], filtered["rows_out"]) == (6, 2)


@requires_vortex
def test_sql_read_vortex_and_copy(session, tmp_path):
    path = tmp_path / "copied.vortex"
    session.register("src", sample())
    session.execute(f"COPY (SELECT id, name FROM src WHERE id < 5 ORDER BY id) TO '{path}' (FORMAT VORTEX)")
    rows = pa.table(session.sql(f"SELECT name FROM read_vortex('{path}')").collect())
    assert rows.column("name").to_pylist() == [None, "n1", "n2", "n3", "n4"]
    session.register("v", path)
    total = pa.table(session.sql("SELECT sum(id) AS total FROM v").collect())
    assert total.column("total").to_pylist() == [10]


@requires_vortex
def test_decimal_reductions_across_files(tmp_path):
    files = [tmp_path / "a.vortex", tmp_path / "b.vortex"]
    data = pa.table({
        "id": [1, 2, 3, 4, 5, 6, 7],
        "price": pa.array([Decimal(v) if v else None for v in
                           ("-1.25", "2.50", None, "4.50", "3.75", "-2.25", "1.50")], pa.decimal128(15, 2)),
        "rate": pa.array([Decimal(v) if v else None for v in
                          ("0.20", "0.40", "0.50", None, "0.80", "0.40", "0.60")], pa.decimal128(12, 2)),
    })
    with make_runtime(cpu_threads=2, io_threads=1, memory_limit="16 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="1 MiB") as session:
            for path, part in zip(files, [data.slice(0, 4), data.slice(4)]):
                session.from_arrow(part).write_vortex(path)
            session.register("items", files)
            query = session.sql("SELECT sum(price * rate) AS total FROM items WHERE rate >= 0.40 AND id < 7")
            assert pa.table(query.collect())["total"].to_pylist() == [Decimal("3.1000")]
            with query.stream(max_contexts=1) as stream:
                assert pa.table(stream)["total"].to_pylist() == [Decimal("3.1000")]
            with session.scan_vortex(files).stream(max_contexts=1) as stream:
                batches = list(stream)
            assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
            assert runtime.stats()["held_bytes"] > 0
    assert pa.Table.from_batches([pa.record_batch(batch) for batch in batches]).equals(data)
    del batches
    assert runtime.stats()["held_bytes"] == 0


@requires_vortex
def test_sql_join_filters_probe_and_keeps_duplicate_matches(session, tmp_path):
    path = tmp_path / "probe.vortex"
    probe = pa.table({"k": [None, -7, 0, 1, 2, 93, 94], "payload": list("abcdefg")})
    session.from_arrow(probe).write_vortex(path)
    session.register("probe", path)
    session.register("build", pa.table({"k": [-7, 93, 93], "v": [10, 20, 30]}))
    result = session.sql("""
        SELECT p.payload, b.v FROM probe p JOIN build b ON p.k = b.k ORDER BY b.v
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {"payload": ["b", "f", "f"], "v": [10, 20, 30]}
    scan, = [op for op in result.profile.operators if op["name"] == "VortexScan"]
    assert (scan["rows_in"], scan["rows_out"]) == (7, 2)
    assert (scan["runtime_filter_rows_in"], scan["runtime_filter_rows_pruned"]) == (7, 5)
    join, = [op for op in result.profile.operators if op["name"] == "HashJoin"]
    assert (join["probe_rows"], join["rows_out"]) == (2, 3)


@requires_vortex
def test_composite_join_checks_pairs_and_preserves_anti_rows(session, tmp_path):
    path = tmp_path / "pairs.vortex"
    probe = pa.table({"a": [1, 1, 101, 101, None, 9], "b": pa.array([2, 102, 102, 7, 2, 2], pa.int32()),
                      "id": range(6)})
    build = pa.table({"a": [1, 101], "b": pa.array([2, 102], pa.int32())})
    session.from_arrow(probe).write_vortex(path)
    for how, expected in [("semi", [0, 2]), ("anti", [1, 3, 4, 5])]:
        query = session.scan_vortex(path).join(session.from_arrow(build), on=["a", "b"], how=how)
        result = query.select(qe.col("id")).collect(profile=True)
        assert pa.table(result)["id"].to_pylist() == expected
        scan, = [op for op in result.profile.operators if op["name"] == "VortexScan"]
        # (1, 102) passes both independent filters but fails the pair lookup.
        assert scan["runtime_filter_rows_pruned"] == (3 if how == "semi" else 0)


@requires_vortex
def test_deferred_composite_join_aligns_payload_across_files(session, tmp_path):
    paths = [tmp_path / f"probe-{n}.vortex" for n in range(3)]
    for path, keys, values in zip(paths, [[None, 9, 8], [1, 9, 7], [1, 101, 101]],
                                  [["a", "b", "c"], ["d", "e", "f"], ["g", None, "i"]]):
        session.from_arrow(pa.table({"payload": values, "b": pa.array([2, 2, 102], pa.int32()),
                                     "a": keys})).write_vortex(path)
    build = pa.table({"a": [1, 1, 101], "b": pa.array([2, 2, 102], pa.int32()), "v": [1, 2, 3]})
    result = (session.scan_vortex(paths).join(session.from_arrow(build), on=["a", "b"])
              .select(qe.col("a"), qe.col("payload"), qe.col("v")).collect(profile=True))
    assert pa.table(result).to_pydict() == {"a": [1, 1, 1, 1, 101], "payload": ["d", "d", "g", "g", "i"],
                                           "v": [1, 2, 1, 2, 3]}
    scan, = [op for op in result.profile.operators if op["name"] == "VortexScan"]
    assert (scan["runtime_filter_rows_in"], scan["runtime_filter_rows_pruned"]) == (9, 5)
    assert sum(span["rows"] for span in result.profile.spans if span["name"] == "VortexScan.DeferredPayload") == 4


@requires_vortex
def test_join_with_only_key_bounds_leaves_filtering_to_join(session, tmp_path):
    path = tmp_path / "bounds.vortex"
    session.from_arrow(pa.table({"k": [None, 0, 1, 2, 3, 4]})).write_vortex(path)
    build = session.from_arrow(pa.table({"k": [1, 2, 3], "v": [10, 20, 30]}))
    result = session.scan_vortex(path).join(build, on="k").select(qe.col("v")).collect(profile=True)
    assert pa.table(result)["v"].to_pylist() == [10, 20, 30]
    scan, = [op for op in result.profile.operators if op["name"] == "VortexScan"]
    assert scan["runtime_filter_rows_in"] == 0


@requires_vortex
def test_overwrite_rule(session, tmp_path):
    path = tmp_path / "once.vortex"
    # A collected Result can feed several executions; an imported table cannot.
    source = sample()
    query = session.from_arrow(session.from_arrow(source).collect())
    query.write_vortex(path)
    with pytest.raises(FileExistsError, match="already exists") as error:
        query.write_vortex(path)
    assert error.value.filename == str(path)
    missing = tmp_path / "missing" / "once.vortex"
    with pytest.raises(FileNotFoundError) as error:
        query.write_vortex(missing)
    assert error.value.filename == str(missing)
    profile = query.select(qe.col("id")).write_vortex(path, overwrite=True, profile=True)
    writer, = [op for op in profile.operators if op["name"] == "VortexWrite"]
    assert writer["rows_in"] == writer["rows_out"] == source.num_rows
    assert [field.name for field in session.scan_vortex(path).schema.fields] == ["id"]


@requires_vortex
def test_a_write_that_fails_halfway_names_the_file(session, tmp_path):
    import resource

    path = tmp_path / "large.vortex"
    query = session.sql("SELECT range * 7919 % 100003 AS a FROM range(1000000)")
    old = resource.getrlimit(resource.RLIMIT_FSIZE)
    resource.setrlimit(resource.RLIMIT_FSIZE, (10_000, old[1]))
    try:
        with pytest.raises(OSError, match="Vortex file") as error:
            query.write_vortex(path)
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, old)
    # Vortex does not say which number the system gave.
    assert (error.value.errno, error.value.filename) == (errno.EIO, str(path)) and "/fd/" not in str(error.value)
    assert os.listdir(tmp_path) == []


@requires_vortex
def test_reading_names_the_file(session, tmp_path):
    (tmp_path / "forbidden.vortex").touch(mode=0)
    for name in ["missing.vortex"] + ["forbidden.vortex"] * (os.geteuid() != 0):
        path = str(tmp_path / name)
        with pytest.raises(OSError) as expected:
            open(path, "rb")
        for read in (lambda: session.scan_vortex(path), lambda: session.sql(f"SELECT * FROM read_vortex('{path}')")):
            with pytest.raises(type(expected.value)) as error:
                read()
            assert str(error.value) == str(expected.value) and error.value.filename == path


@requires_vortex
def test_pathlike_and_list(session, tmp_path):
    first, second = tmp_path / "a.vortex", tmp_path / "b.vortex"
    session.from_arrow(pa.table({"id": pa.array([1, 2], pa.int64())})).write_vortex(first)
    session.from_arrow(pa.table({"id": pa.array([3], pa.int64())})).write_vortex(str(second))
    result = pa.table(session.scan_vortex([first, str(second)]).collect())
    assert result.column("id").to_pylist() == [1, 2, 3]


@requires_vortex
def test_folder_and_pattern(session, tmp_path):
    folder = tmp_path / "parts"
    folder.mkdir()
    for name, ids in (("b", [3, 4]), ("a", [1, 2]), ("c", [5])):
        session.from_arrow(pa.table({"id": pa.array(ids, pa.int64()), "x": ids})).write_vortex(folder / f"{name}.vortex")

    def ids(path, **options):
        return pa.table(session.scan_vortex(path, **options).collect()).column("id").to_pylist()

    # The same files as read_vortex and register find, in the same order.
    for path, expected in ((folder, [1, 2, 3, 4, 5]), (folder / "[ab].vortex", [1, 2, 3, 4]), (str(folder / "*.vortex"), [1, 2, 3, 4, 5])):
        assert ids(path) == ids(path, columns=["id"]) == expected
        assert pa.table(session.sql(f"SELECT id FROM read_vortex('{path}')").collect()).column("id").to_pylist() == expected
    assert ids([folder / "c.vortex", folder / "[ab]*"]) == [5, 1, 2, 3, 4]
    with pytest.raises(OSError, match="no files matched Vortex pattern"):
        session.scan_vortex(folder / "x*.vortex")
    with pytest.raises(FileNotFoundError, match="contains no .vortex files"):
        session.scan_vortex(tmp_path)


@pytest.mark.skipif(bool(os.environ.get("QUIXOTE_TEST_VORTEX")), reason="checks a build without Vortex")
def test_not_built_message(session, tmp_path):
    with pytest.raises(NotImplementedError, match="built without Vortex support"):
        session.scan_vortex(tmp_path / "x.vortex")
    with pytest.raises(NotImplementedError, match="built without Vortex support"):
        session.from_arrow(sample()).write_vortex(Path(tmp_path / "x.vortex"))


@requires_vortex
def test_sql_tables_accept_vortex_directories(session, tmp_path):
    folder = tmp_path / "parts"
    folder.mkdir()
    # A subdirectory ending in .parquet must not be mistaken for a Parquet file.
    (folder / "archive.parquet").mkdir()
    session.from_arrow(pa.table({"id": pa.array([2, 3], pa.int64())})).write_vortex(folder / "b.vortex")
    session.from_arrow(pa.table({"id": pa.array([0, 1], pa.int64())})).write_vortex(folder / "a.vortex")
    rows = pa.table(session.sql("SELECT id FROM t", tables={"t": folder}).collect())
    assert rows.column("id").to_pylist() == [0, 1, 2, 3]
    session.register("listed", [folder, folder / "a.vortex"])
    listed = pa.table(session.sql("SELECT id FROM listed").collect())
    assert listed.column("id").to_pylist() == [0, 1, 2, 3, 0, 1]
    # A wrong key leaves the name as it was.
    with pytest.raises(ValueError, match="primary key column not found in listed: no"):
        session.register("listed", folder, primary_key="no")
    assert session.sql("SELECT id FROM listed").collect().num_rows == 6
    session.register("listed", folder, primary_key="id")
    described = pa.table(session.sql("DESCRIBE listed").collect()).to_pylist()
    assert [row["key"] for row in described] == ["PRI"]


@requires_vortex
def test_late_topk_vortex(tmp_path):
    rows = 4000
    tbl = pa.table({
        "k": pa.array([None if i % 19 == 0 else (i * 7) % 23 for i in range(rows)], pa.int64()),
        "id": pa.array(range(rows), pa.int64()),
        "payload": pa.array([f"val-{i}" for i in range(rows)], pa.utf8()),
    })
    p0 = tmp_path / "part0.vortex"
    p1 = tmp_path / "part1.vortex"
    with make_runtime(cpu_threads=4, io_threads=2, memory_limit="256 MiB") as rt, qe.Session(rt, query_memory_limit="64 MiB") as s:
        s.from_arrow(tbl.slice(0, 2000)).write_vortex(p0)
        s.from_arrow(tbl.slice(2000, 2000)).write_vortex(p1)
        s.register("eager_t", tbl)
        # `id DESC` breaks ties against file order, so returning winners in file order fails.
        ref = pa.table(s.sql("SELECT id, payload FROM eager_t ORDER BY k DESC NULLS LAST, id DESC LIMIT 15").collect())
        for threads in (1, 4):
            res = s.sql(
                f"SELECT id, payload FROM read_vortex(['{p0}', '{p1}']) ORDER BY k DESC NULLS LAST, id DESC LIMIT 15"
            ).collect(max_contexts=threads, profile=True)
            names = {op["name"] for op in res.profile.operators}
            assert {"VortexScan", "TopK", "Fetch", "RankGather"} <= names
            assert pa.table(res).equals(ref)
