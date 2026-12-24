"""MIN, MAX and COUNT that the statistics of a Parquet file can answer. They may only do so if they name a value of the
column. Otherwise the rows have to be read, and the answer is the same as over a table in memory either way."""
import datetime as dt
import math
import os
import random
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import MAX, MAX_EXACT, MIN, MIN_EXACT, OLD_MAX, OLD_MIN, edit_statistics
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS, GROUP = 3000, 500


def _numbers(low, high, r):
    return lambda: r.choice([low, high, r.randint(low, high)])


def _table():
    """In the first group `none` and `some` hold only NULL. No column of numbers has its extremes in the first group."""
    r = random.Random(3)
    day, second = dt.date(1970, 1, 1), dt.datetime(1970, 1, 1)
    make = {
        "i8": (pa.int8(), _numbers(-128, 127, r)), "i16": (pa.int16(), _numbers(-2**15, 2**15 - 1, r)),
        "i32": (pa.int32(), _numbers(-2**31, 2**31 - 1, r)), "i64": (pa.int64(), _numbers(-2**63, 2**63 - 1, r)),
        "u8": (pa.uint8(), _numbers(0, 255, r)), "u16": (pa.uint16(), _numbers(0, 2**16 - 1, r)),
        "u32": (pa.uint32(), _numbers(1, 2**32 - 1, r)), "u64": (pa.uint64(), _numbers(1, 2**64 - 1, r)),
        "day": (pa.date32(), lambda: day + dt.timedelta(days=r.randint(-20000, 20000))),
        "stamp": (pa.timestamp("us"), lambda: second + dt.timedelta(microseconds=r.randint(-10**15, 10**15))),
        "zoned": (pa.timestamp("us", "UTC"), lambda: second + dt.timedelta(microseconds=r.randint(-10**15, 10**15))),
        "small": (pa.decimal128(5, 2), lambda: Decimal(r.randint(-99999, 99999)).scaleb(-2)),
        "money": (pa.decimal128(15, 2), lambda: Decimal(r.randint(-10**14, 10**14)).scaleb(-2)),
        "large": (pa.decimal128(38, 0), lambda: Decimal(r.randint(-10**37, 10**37))),
        "text": (pa.string(), lambda: r.choice(["", "a", "ab", "zebra", "Zebra", "é", "日本", "\U0001f600", "z" * r.randint(1, 90)])),
        "raw": (pa.binary(), lambda: bytes(r.randint(0, 255) for _ in range(r.randint(0, 6)))),
        "flag": (pa.bool_(), lambda: r.random() < 0.5),
        "f32": (pa.float32(), lambda: r.choice([0.0, -0.0, 1.5, -2.5, math.inf])),
        "f64": (pa.float64(), lambda: r.choice([0.0, -0.0, 1.5, -2.5, math.nan])),
        "none": (pa.int64(), lambda: None), "some": (pa.string(), lambda: f"s{r.randint(0, 99)}"),
    }
    columns = {name: pa.array([None if r.random() < 0.05 or (name == "some" and i < GROUP) else value() for i in range(ROWS)], kind)
               for name, (kind, value) in make.items()}
    return pa.table({**columns, "id": pa.array(range(ROWS), pa.int64())})


TABLE = _table()
ANSWERED = [name for name in TABLE.column_names if name not in ("flag", "f32", "f64")]


def ask(session, query, contexts=None):
    result = session.sql(query).collect(max_contexts=contexts, profile=True)
    scans = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
    return pa.table(result), sum(op["pages_total"] for op in scans), sum(op["row_groups_pruned"] for op in scans)


def equal(a, b):
    """Also for NaN, and with the sign of zero."""
    return a.schema.equals(b.schema) and all(repr(x) == repr(y) for x, y in zip(a.to_pylist(), b.to_pylist(), strict=True))


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    folder = tmp_path_factory.mktemp("extremes")
    pq.write_table(TABLE, folder / "arrow.parquet", row_group_size=GROUP)
    pq.write_table(TABLE, folder / "indexed.parquet", row_group_size=GROUP, write_page_index=True, use_dictionary=False)
    pq.write_table(TABLE, folder / "bare.parquet", row_group_size=GROUP, write_statistics=False)
    pq.write_table(TABLE, folder / "partly.parquet", row_group_size=GROUP, write_statistics=["i64", "text"])
    with make_runtime(cpu_threads=4, io_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("memory", TABLE)
        session.sql("SELECT * FROM memory").write_parquet(folder / "own.parquet", row_group_rows=GROUP, page_rows=100)
        for name in ("arrow", "indexed", "bare", "partly", "own"):
            session.register(name, str(folder / f"{name}.parquet"))
        session.register("both", session.scan_parquet([str(folder / "bare.parquet"), str(folder / "arrow.parquet")]))
        session.register("twice", pa.concat_tables([TABLE, TABLE]))
        yield session


@pytest.mark.parametrize("file", ["arrow", "indexed", "own", "bare", "partly"])
@pytest.mark.parametrize("name", TABLE.column_names)
def test_each_type(session, file, name):
    for what in (f"min({name}), max({name})", f"max({name})", f"count({name})", f"count(*), max({name}), count({name}), min({name})"):
        expected, _, _ = ask(session, f"SELECT {what} FROM memory")
        for contexts in (1, 4):
            actual, pages, pruned = ask(session, f"SELECT {what} FROM {file}", contexts)
            assert equal(actual, expected), (what, contexts)
        # Our writer cuts long texts, so some groups may have to be read.
        if file in ("arrow", "indexed") and (name in ANSWERED or what.startswith("count(" + name)):
            assert (pages, pruned) == (0, ROWS // GROUP), what
        if file == "bare":
            assert pages > 0 and pruned == 0


def test_all_columns_at_once(session):
    what = ", ".join(f"min({name}), count({name}), max({name})" for name in ANSWERED)
    expected, _, _ = ask(session, f"SELECT count(*), {what} FROM memory")
    for file in ("arrow", "own", "bare", "partly"):
        actual, pages, _ = ask(session, f"SELECT count(*), {what} FROM {file}")
        assert equal(actual, expected), file
        assert (pages == 0) == (file == "arrow") or file == "own"


def test_groups_that_are_read_and_others_mix(session):
    # One of the two files has no statistics.
    what = "count(*), min(i64), max(u64), min(text), max(text), count(some), max(money), min(none)"
    expected, _, _ = ask(session, f"SELECT {what} FROM twice")
    actual, pages, pruned = ask(session, f"SELECT {what} FROM both")
    assert equal(actual, expected) and pages > 0 and pruned == ROWS // GROUP


@pytest.mark.parametrize("query", [
    "SELECT min(i64), max(text) FROM {t} WHERE id > 700",
    "SELECT min(i64), count(*) FROM {t} WHERE i64 IS NOT NULL",
    "SELECT max(id), count(*) FROM (SELECT id FROM {t} ORDER BY id LIMIT 10)",
    "SELECT max(id) FROM (SELECT DISTINCT i8, id % 7 AS id FROM {t})",
    "SELECT max(id + 1), min(-id) FROM {t}",
    "SELECT max(id), sum(id) FROM {t}",
    "SELECT max(id), count(DISTINCT i8) FROM {t}",
    "SELECT max(id) FILTER (WHERE i8 > 0), max(id) FROM {t}",
    "SELECT i8, max(id) FROM {t} GROUP BY i8 ORDER BY i8",
    "SELECT max(length(text)), max(text) FROM {t}",
    "SELECT max(a.id), min(b.text) FROM {t} a JOIN {t} b ON a.id = b.id WHERE b.i8 = 5",
    "SELECT id, text FROM {t} WHERE i64 = (SELECT max(i64) FROM {t}) ORDER BY id",
    "SELECT max(id) FROM {t} HAVING count(*) > 5",
    "SELECT max(id) FROM {t} HAVING count(i8) > 5000",
    "WITH m AS (SELECT min(day) AS a, max(day) AS b FROM {t}) SELECT count(*) FROM {t}, m WHERE day = a OR day = b",
])
def test_other_queries_still_look_at_the_rows(session, query):
    expected, _, _ = ask(session, query.format(t="memory"))
    for file in ("arrow", "own"):
        assert equal(ask(session, query.format(t=file))[0], expected), file


def test_threads_share_only_groups_that_are_read(tmp_path):
    # Of more than 65,536 rows, so that several threads would read one group.
    rows = 150_000
    table = pa.table({"n": pa.array([(i * 7919) % rows for i in range(rows)], pa.int64()), "s": [f"t{i % 977}" for i in range(rows)]})
    pq.write_table(table, tmp_path / "known.parquet", row_group_size=rows)
    pq.write_table(table.slice(10), tmp_path / "bare.parquet", row_group_size=rows, write_statistics=False)
    with make_runtime(cpu_threads=8, io_threads=2) as runtime, qe.Session(runtime) as session:
        for files, count, read in ((["known"], rows, False), (["known", "bare"], 2 * rows - 10, True)):
            session.register("_".join(files), session.scan_parquet([str(tmp_path / f"{name}.parquet") for name in files]))
            result, pages, pruned = ask(session, "SELECT count(*) AS a, count(s) AS b, min(n) AS c, max(n) AS d, max(s) AS e "
                                                 f"FROM {'_'.join(files)}")
            assert result.to_pylist() == [{"a": count, "b": count, "c": 0, "d": rows - 1, "e": "t99"}]
            assert (pages > 0) == read and pruned == 1


def test_the_profile_counts_the_rows_all_the_same(session):
    rows = [[(op["name"], op["rows_in"], op["rows_out"]) for op in session.sql(
        f"SELECT count(*), max(i64) FROM {file}").collect(profile=True).profile.operators] for file in ("arrow", "bare")]
    assert rows[0] == rows[1] and rows[0][0][1:] == (ROWS, ROWS)


def test_statistics_leave_the_memory_to_the_pages(tmp_path):
    # PyArrow writes no statistics for texts as long as those of the second group, so it is read.
    names = [f"c{i:02}" for i in range(24)]
    groups = [pa.table({c: ["abcde"[i % 5] + c * n for i in range(40)] for c in names}) for n in (700, 1700)]
    for name, statistics in (("bare", False), ("first", True)):
        with pq.ParquetWriter(tmp_path / name, groups[0].schema, write_statistics=statistics, use_dictionary=False,
                              compression="NONE") as writer:
            for group in groups:
                writer.write_table(group)
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        def answer(name, limit=None):
            session.register(name, tmp_path / name)
            values = ", ".join(f"min({c}), max({c})" for c in names)
            return pa.table(session.sql(f"SELECT {values} FROM {name}").collect(memory_limit=limit))

        # Find how little is enough to read all rows. With statistics, whose texts take 100 KB in the
        # first group, it has to be about enough too.
        too_little, enough = 2**16, 2**26
        while enough - too_little > 2**12:
            limit = (too_little + enough) // 2
            try:
                answer("bare", limit)
                enough = limit
            except MemoryError:
                too_little = limit
        assert answer("first", enough + 2**15).equals(answer("bare"))


def test_no_rows(tmp_path):
    pq.write_table(TABLE.slice(0, 0), tmp_path / "empty.parquet")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", str(tmp_path / "empty.parquet"))
        assert ask(session, "SELECT count(*) AS a, count(id) AS b, min(id) AS c, max(text) AS d FROM t")[0].to_pylist() == [
            {"a": 0, "b": 0, "c": None, "d": None}]


def rewrite_footer(path, old, new):
    """Changes the metadata at the end of a file. Its fields say nothing about their own length, so they can be left out."""
    data = path.read_bytes()
    size = int.from_bytes(data[-8:-4], "little")
    footer = data[-8 - size:-8]
    assert old in footer
    footer = footer.replace(old, new)
    path.write_bytes(data[:-8 - size] + footer + len(footer).to_bytes(4, "little") + b"PAR1")


# The end of the statistics in Thrift's compact form: the smallest value with its length, the marks for the largest and
# the smallest one (0x11 is true and 0x12 false), and the end of the structure.
@pytest.mark.parametrize("marks, text_counts, number_counts", [
    (b"\x11\x11", True, True), (b"\x12\x11", False, False), (b"\x11\x12", False, False), (b"", False, True)])
def test_marks_decide(tmp_path, marks, text_counts, number_counts):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"s": ["bbb", "abc", "xyz"], "n": pa.array([1000, 77, 5000], pa.int64())}), path, use_dictionary=False)
    rewrite_footer(path, b"\x03abc\x11\x11\x00", b"\x03abc" + marks + b"\x00")
    rewrite_footer(path, b"\x08" + (77).to_bytes(8, "little") + b"\x11\x11\x00", b"\x08" + (77).to_bytes(8, "little") + marks + b"\x00")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", str(path))
        text, pages, _ = ask(session, "SELECT min(s) AS a, max(s) AS b, count(s) AS c FROM t")
        assert text.to_pylist() == [{"a": "abc", "b": "xyz", "c": 3}] and (pages == 0) == text_counts
        number, pages, _ = ask(session, "SELECT min(n) AS a, max(n) AS b FROM t")
        assert number.to_pylist() == [{"a": 77, "b": 5000}] and (pages == 0) == number_counts


@pytest.mark.parametrize("kind", [pa.int32(), pa.int64(), pa.uint32(), pa.decimal128(12, 2), pa.date32()], ids=str)
@pytest.mark.parametrize("old, new, marks, counts", [
    ((10, 20), (10, 20), (), True),
    ((10, 20), (0, 100), (), False),  # Wider bounds without a mark are allowed.
    ((10, 20), (0, 20), (), False),
    ((), (0, 100), (), False),
    ((), (10, 20), (), False),
    ((), (10, 20), (True, True), True),
    ((10, 20), (0, 100), (False, False), False),
    ((10, 20), (10, 20), (False, True), False),
    ((10, 20), (), (), True),
])
def test_only_actual_extremes_of_numbers_count(tmp_path, kind, old, new, marks, counts):
    path = tmp_path / "t.parquet"
    column = pa.array([20, 10, 15], pa.int64()).cast(pa.int32()).cast(kind)
    pq.write_table(pa.table({"n": column}), path, store_decimal_as_integer=True)
    size, scale = (4 if kind in (pa.int32(), pa.uint32(), pa.date32()) else 8), (100 if pa.types.is_decimal(kind) else 1)

    def change(statistics, group):
        for number in (MIN, MAX, OLD_MIN, OLD_MAX, MIN_EXACT, MAX_EXACT):
            statistics.pop(number, None)
        for names, values in (((OLD_MIN, OLD_MAX), old), ((MIN, MAX), new)):
            statistics.update(zip(names, ((value * scale).to_bytes(size, "little") for value in values)))
        statistics.update(zip((MIN_EXACT, MAX_EXACT), marks))

    edit_statistics(path, "n", change)
    # The old fields order numbers as signed ones, so they say nothing here.
    counts &= not pa.types.is_unsigned_integer(kind) or bool(marks)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        answer, pages, _ = ask(session, "SELECT min(n) AS a, max(n) AS b FROM t")
        assert answer.to_pylist() == [{"a": column[1].as_py(), "b": column[0].as_py()}]
        assert (pages == 0) == counts


def test_an_unknown_number_of_nulls_is_counted(tmp_path):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"s": ["bbb", None, "xyz"]}), path, use_dictionary=False)
    # Leaves out the number of NULLs (field 3, here 1), so that the largest value (field 5) comes first.
    rewrite_footer(path, b"\x36\x02\x28\x03xyz", b"\x58\x03xyz")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", str(path))
        assert ask(session, "SELECT min(s) AS a, max(s) AS b FROM t")[:2] == (pa.table({"a": ["bbb"], "b": ["xyz"]}), 0)
        counted, pages, _ = ask(session, "SELECT max(s) AS b, count(s) AS c FROM t")
        assert counted.to_pylist() == [{"b": "xyz", "c": 2}] and pages > 0


def test_long_texts_that_our_writer_cuts(tmp_path):
    # Both begin alike for longer than the statistics reach. The second group has short ones.
    texts = ["m" * 3000 + "a", "m" * 3000 + "z", "n", "o"]
    path = tmp_path / "t.parquet"
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("memory", pa.table({"s": texts}))
        session.sql("SELECT * FROM memory").write_parquet(path, row_group_rows=2, page_rows=2)
        session.register("t", str(path))
        result, pages, pruned = ask(session, "SELECT min(s) AS a, max(s) AS b, count(*) AS n FROM t")
        assert result.to_pylist() == [{"a": texts[0], "b": "o", "n": 4}]
        assert pages > 0 and pruned == 1
