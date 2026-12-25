"""TIME and TIMESTAMP columns in files that Quixote writes, as PyArrow, DuckDB and Quixote itself read them."""
import base64
import os

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import converted_types, keep_only_old_annotations

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

PER_SECOND = {"s": 1, "ms": 1000, "us": 1_000_000, "ns": 1_000_000_000}
NAMES = {"ms": "milliseconds", "us": "microseconds", "ns": "nanoseconds"}
# TIME_MILLIS, TIME_MICROS, TIMESTAMP_MILLIS and TIMESTAMP_MICROS. There is none for nanoseconds.
OLD = {("time", "ms"): 7, ("time", "us"): 8, ("timestamp", "ms"): 9, ("timestamp", "us"): 10}


def in_file(unit):
    """Parquet has no seconds."""
    return "ms" if unit == "s" else unit


def time_type(unit):
    return pa.time32(unit) if unit in ("s", "ms") else pa.time64(unit)


TYPES = {f"time {unit}": (time_type(unit), unit) for unit in PER_SECOND}
TYPES |= {f"timestamp {unit}{' utc' if zone else ''}": (pa.timestamp(unit, zone), unit) for unit in PER_SECOND for zone in (None, "UTC")}


@pytest.fixture(params=TYPES)
def kind(request):
    return TYPES[request.param]


def ticks(column):
    if isinstance(column, pa.ChunkedArray):
        column = column.combine_chunks()
    return column.cast(pa.int32() if pa.types.is_time32(column.type) else pa.int64()).to_pylist()


def as_type(values, kind):
    return pa.array(values, pa.int32() if pa.types.is_time32(kind) else pa.int64()).cast(kind)


def write(path, table, **options):
    with qe.Session() as session:
        session.from_arrow(table.combine_chunks().to_batches()[0]).write_parquet(path, **options)
    return pq.ParquetFile(path)


def written(kind, unit):
    """The type in the file."""
    if pa.types.is_timestamp(kind):
        return pa.timestamp(in_file(unit), kind.tz)
    return time_type(in_file(unit))


def test_type_and_values(tmp_path, kind):
    kind, unit = kind
    scale = 1000 if unit == "s" else 1
    # The first and the last tick of a day, and for timestamps also before 1970.
    values = [0, None, 86_400 * PER_SECOND[unit] - 1, 45_045 * PER_SECOND[unit]] + [-1] * pa.types.is_timestamp(kind)
    path = tmp_path / "t.parquet"
    file = write(path, pa.table({"t": as_type(values, kind)}))

    column = file.schema.column(0)
    timestamp, utc = pa.types.is_timestamp(kind), pa.types.is_timestamp(kind) and kind.tz is not None
    assert column.physical_type == ("INT32" if kind in (pa.time32("s"), pa.time32("ms")) else "INT64")
    assert column.logical_type.type == ("TIMESTAMP" if timestamp else "TIME")
    assert f"isAdjustedToUTC={str(utc).lower()}, timeUnit={NAMES[in_file(unit)]}" in str(column.logical_type)
    # The format demands the old annotation without UTC, too.
    assert converted_types(path) == [OLD.get(("timestamp" if timestamp else "time", in_file(unit)))]

    want = [None if v is None else v * scale for v in values]
    back = file.read()["t"]
    assert back.type == written(kind, unit) and ticks(back) == want
    # PyArrow writes the same type.
    pq.write_table(pa.table({"t": as_type(values, kind)}), tmp_path / "arrow.parquet")
    assert str(pq.ParquetFile(tmp_path / "arrow.parquet").schema.column(0)) == str(column)

    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        ours, theirs = (db.execute(f"SELECT typeof(t), t::VARCHAR FROM '{tmp_path / name}'").fetchall() for name in ("t.parquet", "arrow.parquet"))
    assert ours == theirs and len(ours) == len(values)
    assert ours[0][0].startswith("TIMESTAMP" if timestamp else "TIME")

    if timestamp:
        with qe.Session() as session:
            again = session.scan_parquet(path).collect().to_arrow()["t"]
        assert again.type == written(kind, unit) and ticks(again) == want


def test_readers_that_know_only_the_old_annotations(tmp_path, kind):
    """Without them, such a reader takes the column for plain integers."""
    kind, unit = kind
    path = tmp_path / "t.parquet"
    write(path, pa.table({"t": as_type([0, 5], kind)}))
    keep_only_old_annotations(path)
    name = "TIMESTAMP" if pa.types.is_timestamp(kind) else "TIME"
    with duckdb.connect() as db:
        assert db.execute(f"SELECT DISTINCT typeof(t) FROM '{path}'").fetchall() == [("BIGINT" if unit == "ns" else name,)]


def test_statistics_and_page_index(tmp_path, kind):
    kind, unit = kind
    scale = 1000 if unit == "s" else 1
    values = [None if i % 10 == 3 else i for i in range(400)]
    table = pa.table({"i": range(400), "t": as_type(values, kind)})
    path = tmp_path / "t.parquet"
    file = write(path, table, row_group_rows=200, page_rows=50)
    assert file.metadata.num_row_groups == 2
    for group, (low, high) in enumerate([(0, 199), (200, 399)]):
        chunk = file.metadata.row_group(group).column(1)
        assert chunk.has_column_index and chunk.has_offset_index
        assert chunk.statistics.null_count == 20
        assert [chunk.statistics.min_raw, chunk.statistics.max_raw] == [low * scale, high * scale]
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        pages = db.execute("SELECT row_group_id * 200 + first_row_index, num_rows, min_value, max_value, null_count, boundary_order "
                           "FROM parquet_page_index(?) WHERE path_in_schema = 't' ORDER BY 1", [str(path)]).fetchall()
        assert [page[:2] for page in pages] == [(first, 50) for first in range(0, 400, 50)]
        for first, count, low, high, nulls, order in pages:
            want = db.execute(f"SELECT min(t)::VARCHAR, max(t)::VARCHAR FROM '{path}' WHERE i >= {first} AND i < {first + count}").fetchone()
            assert (low, high) == want and nulls == 5 and order == "ASCENDING"
    # A reader that skips row groups and pages by these limits finds the same rows.
    text = "TIME '00:00:00'" if not pa.types.is_timestamp(kind) else "TIMESTAMPTZ '1970-01-01 00:00:00+00'" if kind.tz else "TIMESTAMP '1970-01-01'"
    at = f"{text} + INTERVAL {250 * 1000 // PER_SECOND[unit] if unit in ('s', 'ms') else 0} MILLISECOND"
    if unit in ("s", "ms"):
        with duckdb.connect() as db:
            assert [i for i, in db.execute(f"SELECT i FROM '{path}' WHERE t >= {at} ORDER BY i").fetchall()] == [i for i in range(250, 400) if i % 10 != 3]
    if pa.types.is_timestamp(kind):
        with qe.Session() as session:
            session.register("t", path)
            for low in (0, 199, 200, 251, 399, 400):
                bound = pa.table({"b": as_type([low], kind)})
                got = session.sql("SELECT i FROM t WHERE t >= (SELECT b FROM bound) ORDER BY i", tables={"bound": bound}).to_arrow()
                assert got["i"].to_pylist() == [i for i in range(low, 400) if i % 10 != 3]


@pytest.mark.parametrize("values,encoding", [
    ([i % 3 for i in range(3000)], "RLE_DICTIONARY"),
    (list(range(3000)), "the smallest"),
    ([i * 2_654_435_761 % 86_399 for i in range(3000)], "the smallest"),
], ids=["few values", "in steps", "without order"])
def test_encodings(tmp_path, kind, values, encoding):
    kind, unit = kind
    scale = 1000 if unit == "s" else 1
    path = tmp_path / "t.parquet"
    file = write(path, pa.table({"t": as_type(values, kind)}), compression="uncompressed")
    chunk = file.metadata.row_group(0).column(0)
    # Only 32-bit times are tried with deltas so far, which are smaller for them even without order.
    if encoding != "RLE_DICTIONARY":
        encoding = "DELTA_BINARY_PACKED" if pa.types.is_time32(kind) else "PLAIN"
    # A page with the entries of a dictionary is PLAIN as well.
    assert encoding in chunk.encodings and chunk.has_dictionary_page == (encoding == "RLE_DICTIONARY")
    assert ticks(file.read()["t"]) == [v * scale for v in values]
    with duckdb.connect() as db:
        assert db.execute(f"SELECT count(DISTINCT t), min(t) = max(t) FROM '{path}'").fetchone() == (len(set(values)), False)


def test_inside_nested_values(tmp_path, kind):
    kind, unit = kind
    scale = 1000 if unit == "s" else 1
    item = lambda *values: as_type(list(values), kind)
    table = pa.table({
        "list": pa.ListArray.from_arrays([0, 3, 3, 4], item(1, None, 3, 4)),
        "struct": pa.StructArray.from_arrays([item(5, None, 7), pa.array(["a", "b", None])], ["t", "s"]),
        "map": pa.MapArray.from_arrays([0, 1, 1, 3], pa.array(["x", "y", "z"]), item(8, None, 9)),
        "long": pa.array(["p", None, "q"], pa.large_string()),
        "t": item(10, None, 11),
    })
    path = tmp_path / "t.parquet"
    file = write(path, table)
    back, stored = file.read(), written(kind, unit)
    assert back.schema.field("t").type == stored and back.schema.field("list").type.value_type == stored
    # The file also holds the schema of Arrow, because of the nested and the long columns. It must say the same.
    arrow = pa.ipc.read_schema(pa.py_buffer(base64.b64decode(file.metadata.metadata[b"ARROW:schema"])))
    assert [arrow.field("t").type, arrow.field("list").type.value_type, arrow.field("struct").type.field("t").type,
            arrow.field("map").type.item_type] == [stored] * 4
    # The old annotations: of the list, the time and the text of the struct, key and value of the map, and the flat columns.
    old, utf8 = OLD.get(("timestamp" if pa.types.is_timestamp(kind) else "time", in_file(unit))), 0
    assert converted_types(path) == [old, old, utf8, utf8, old, utf8, old]
    assert back.schema.field("long").type == pa.large_string()
    times = lambda *values: [None if v is None else v * scale for v in values]
    assert ticks(back["list"].combine_chunks().flatten()) == times(1, None, 3, 4)
    assert ticks(back["struct"].combine_chunks().field("t")) == times(5, None, 7)
    assert ticks(back["map"].combine_chunks().items) == times(8, None, 9)
    assert ticks(back["t"]) == times(10, None, 11)
    pq.write_table(table, tmp_path / "arrow.parquet")
    with duckdb.connect() as db:
        ours, theirs = (db.execute(f"SELECT list::VARCHAR, struct::VARCHAR, map::VARCHAR, t::VARCHAR FROM '{tmp_path / name}'").fetchall()
                        for name in ("t.parquet", "arrow.parquet"))
    assert ours == theirs and len(ours) == 3


@pytest.mark.parametrize("unit", PER_SECOND)
@pytest.mark.parametrize("nested", [False, True])
def test_times_outside_the_day_are_refused(tmp_path, unit, nested):
    """Arrow and C++ can hold them. DuckDB rejects a file that does."""
    day = 86_400 * PER_SECOND[unit]
    for value in (-1, day):
        times = as_type([0, value], time_type(unit))
        table = pa.table({"t": pa.ListArray.from_arrays([0, 1, 2], times) if nested else times})
        with pytest.raises(ValueError, match="Parquet TIME requires values from 00:00:00 to before 24:00:00"):
            write(tmp_path / "t.parquet", table)
        assert not (tmp_path / "t.parquet").exists()


def test_seconds_that_do_not_fit(tmp_path):
    most = (2**63 - 1) // 1000
    path = tmp_path / "t.parquet"
    file = write(path, pa.table({"t": pa.array([-most, most], pa.int64()).cast(pa.timestamp("s"))}))
    assert ticks(file.read()["t"]) == [-most * 1000, most * 1000]
    for value in (most + 1, -most - 1):
        with pytest.raises(ValueError, match=r"Parquet has no seconds, and this timestamp\(s\) value is too large"):
            write(tmp_path / "large.parquet", pa.table({"t": pa.array([value], pa.int64()).cast(pa.timestamp("s"))}))
        assert not (tmp_path / "large.parquet").exists()


@pytest.mark.parametrize("zone", ["Europe/Berlin", "+02:00"])
def test_other_zones_are_refused(tmp_path, zone):
    """A file can only say whether a timestamp is in UTC."""
    with pytest.raises(NotImplementedError, match=r"does not support timestamp\(ms, .*\) \(column t\)"):
        write(tmp_path / "t.parquet", pa.table({"t": pa.array([1], pa.timestamp("ms", zone))}))


def test_copy(tmp_path):
    path = tmp_path / "t.parquet"
    with qe.Session() as session:
        session.execute(f"""COPY (SELECT TIMESTAMP '2024-01-02 03:04:05'::TIMESTAMP(0) AS s, '2024-01-02 03:04:05.123'::TIMESTAMP(3) AS ms,
            '2024-01-02 03:04:05.123456789'::TIMESTAMP(9) AS ns, TIME '13:45:31.123456' AS t, '13:45:31.5'::TIME(3) AS t3)
            TO '{path}' (FORMAT parquet)""")
    with duckdb.connect() as db:
        assert db.execute(f"SELECT s::VARCHAR, ms::VARCHAR, ns::VARCHAR, t::VARCHAR, t3::VARCHAR FROM '{path}'").fetchall() == [
            ("2024-01-02 03:04:05", "2024-01-02 03:04:05.123", "2024-01-02 03:04:05.123456789", "13:45:31.123456", "13:45:31.5")]
