import os
import gc
import sys
import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
import quixote as qe
from parquet_footer import set_codec
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.mark.parametrize("width", [1, 2, 3, 5, 8, 15, 16, 17, 36])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("string_type", [pa.string(), pa.large_string()])
def test_dictionary_strings_of_one_width(tmp_path, width, version, string_type):
    # A dictionary whose entries all have one width is expanded by ID, with no
    # offset lookup. The values must match for dense and filtered reads, for a
    # column with nulls, and for a column whose second row group has a
    # dictionary of mixed widths.
    n = 20_000
    labels = [chr(ord("a") + i) for i in range(26)] if width == 1 else [f"{i:0{width}d}" for i in range(97)]
    fixed = [labels[i * 7 % len(labels)] for i in range(n)]
    mixed = [label if i < n // 2 else label + "x" * (i % 3) for i, label in enumerate(fixed)]
    table = pa.table({
        "k": pa.array(range(n), pa.int64()),
        "fixed": pa.array(fixed, string_type),
        "nullable": pa.array([None if i % 11 == 0 else label for i, label in enumerate(fixed)], string_type),
        "mixed": pa.array(mixed, string_type),
    })
    path = tmp_path / "labels.parquet"
    pq.write_table(table, path, use_dictionary=True, row_group_size=n // 2, data_page_size=4096,
                   data_page_version=version, compression="zstd")
    metadata = pq.ParquetFile(path).metadata
    assert metadata.num_row_groups == 2
    for group in range(2):
        for column in range(1, 4):
            chunk = metadata.row_group(group).column(column)
            assert {"RLE_DICTIONARY", "PLAIN_DICTIONARY"} & set(chunk.encodings)
            assert chunk.dictionary_page_offset is not None
    sparse = list(range(3, n, 997))
    for threads in (1, 4):
        with make_runtime(cpu_threads=threads, io_threads=1) as runtime, qe.Session(runtime) as session:
            scan = session.scan_parquet(path)
            assert pa.table(scan.collect()).sort_by("k").equals(table)
            dense = scan.filter((qe.col("k") >= 100) & (qe.col("k") < n - 100))
            assert pa.table(dense.collect()).sort_by("k").equals(table.slice(100, n - 200))
            picked = scan.filter(qe.col("k").is_in(sparse))
            assert pa.table(picked.collect()).sort_by("k").equals(table.take(sparse))


@pytest.mark.parametrize("kind", ["int64", "date32", "decimal32", "decimal64"])
@pytest.mark.parametrize("codec", ["NONE", "zstd"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_delta_integer_pages(tmp_path, kind, codec, version):
    if kind == "int64":
        dtype = pa.int64()
        values = [-(1 << 63), (1 << 63) - 1, -1, 0, 1] * 2001
        bound = 0
    elif kind == "date32":
        dtype = pa.date32()
        values = [dt.date(1970, 1, 1) + dt.timedelta(days=i % 1001 - 500) for i in range(10005)]
        bound = dt.date(1970, 1, 1)
    else:
        precision = 9 if kind == "decimal32" else 18
        dtype = pa.decimal128(precision, 2)
        maximum = Decimal(10 ** precision - 1).scaleb(-2)
        values = [-maximum, maximum, Decimal("-1.25"), Decimal("0.00"), Decimal("3.50")] * 2001
        bound = Decimal("0.00")
    values = [None if i % 7 == 0 else value for i, value in enumerate(values)]
    path = tmp_path / "delta.parquet"
    pq.write_table(pa.table({"x": pa.array(values, type=dtype)}), path, use_dictionary=False,
                   column_encoding="DELTA_BINARY_PACKED", store_decimal_as_integer=True,
                   compression=codec, data_page_version=version, row_group_size=4097,
                   data_page_size=1024, write_batch_size=127)
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime, query_memory_limit="2 MiB") as session:
        scan = session.scan_parquet(str(path))
        assert pa.table(scan.collect(max_contexts=3)).to_pydict() == {"x": values}
        selected = scan.filter(qe.col("x") < bound)
        assert pa.table(selected.collect(max_contexts=3)).to_pydict() == {
            "x": [v for v in values if v is not None and v < bound]}
        with scan.stream(max_contexts=1) as stream:
            retained = pa.RecordBatchReader.from_stream(stream).read_all()
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
    assert retained.schema.field("x").type == dtype
    assert retained.to_pydict() == {"x": values}


@pytest.mark.parametrize("precision,integer", [(9, True), (15, True), (9, False), (15, False), (38, False)])
@pytest.mark.parametrize("codec", ["NONE", "zstd"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("nullable", [False, True])
def test_decimal_scan_and_write(tmp_path, precision, integer, codec, version, dictionary, nullable):
    path, output = tmp_path / "decimal.parquet", tmp_path / "selected.parquet"
    values = [Decimal("1.25"), None if nullable else Decimal("2.00"), Decimal("-3.50"), Decimal("0.00"),
              Decimal("9876.54") if precision < 38 else Decimal("123456789012345678901234567890123456.78")]
    table = pa.Table.from_arrays([pa.array(values, type=pa.decimal128(precision, 2))],
        schema=pa.schema([pa.field("x", pa.decimal128(precision, 2), nullable=nullable)]))
    pq.write_table(table, path, compression=codec, data_page_version=version, use_dictionary=dictionary,
                   store_decimal_as_integer=integer, row_group_size=2)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        assert pa.table(scan.collect()).to_pydict() == {"x": values}
        selected = scan.filter(qe.col("x") < Decimal("2"))
        result = selected.select(qe.col("x").sum().alias("total")).collect()
        assert pa.table(result).schema.field("total").type == pa.decimal128(38, 2)
        assert pa.table(result).to_pydict() == {"total": [Decimal("-2.25")]}
        selected.sink_parquet(str(output), row_group_rows=2, page_rows=1)
    actual = pq.read_table(output)
    assert actual.schema.field("x").type == pa.decimal128(precision, 2)
    assert actual.schema.field("x").nullable == nullable
    assert actual.to_pydict() == {"x": [Decimal("1.25"), Decimal("-3.50"), Decimal("0.00")]}


@pytest.mark.parametrize("precisions", [(9, 15), (15, 9), (9, 38), (38, 9), (15, 38), (38, 15)])
def test_decimal_cross_width_expressions(tmp_path, precisions):
    path = tmp_path / "mixed-decimals.parquet"
    pq.write_table(pa.table({
        "x": pa.array([Decimal("1.25"), None, Decimal("-3.50"), Decimal("2.00")],
                      type=pa.decimal128(precisions[0], 2)),
        "y": pa.array([Decimal("1.5"), Decimal("2.0"), Decimal("-1.0"), None],
                      type=pa.decimal128(precisions[1], 1)),
    }), path, store_decimal_as_integer=True, compression="zstd", use_dictionary=False)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        x, y = qe.col("x"), qe.col("y")
        result = pa.table(scan.select((x + y).alias("add"), (x * y).alias("mul"),
                                     (x <= y).alias("le")).collect())
        assert result.to_pydict() == {
            "add": [Decimal("2.75"), None, Decimal("-4.50"), None],
            "mul": [Decimal("1.875"), None, Decimal("3.500"), None],
            "le": [True, None, True, None],
        }
        selected = scan.filter(x < y)
        assert pa.table(selected.select(((x + y) * Decimal("2.0")).alias("v")).collect()).to_pydict() == {
            "v": [Decimal("5.500"), Decimal("-9.000")]}
        groups = pa.table(scan.group_by((x < y).alias("key")).agg(
            (x * y).sum().alias("total"), qe.count_rows().alias("rows")).collect())
        assert {row["key"]: (row["total"], row["rows"]) for row in groups.to_pylist()} == {
            True: (Decimal("5.375"), 2), None: (None, 2)}


@pytest.mark.parametrize("integer", [False, True])
@pytest.mark.parametrize("dictionary", [False, True])
def test_q6_wide_parquet(tmp_path, integer, dictionary):
    from tpch_fixture import Q6_COLUMNS, q6_full_input, q6_filtered
    path = tmp_path / "lineitem.parquet"
    pq.write_table(q6_full_input(), path, store_decimal_as_integer=integer, use_dictionary=dictionary,
                   compression="zstd", data_page_version="2.0", row_group_size=2)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        selected = q6_filtered(session.scan_parquet(str(path), columns=Q6_COLUMNS))
        revenue = qe.col("l_extendedprice") * qe.col("l_discount")
        result = selected.select(revenue.sum().alias("revenue")).collect()
        assert pa.table(result).schema.field("revenue").type == pa.decimal128(38, 4)
        assert pa.table(result).to_pydict() == {"revenue": [Decimal("19.0000")]}


def test_projection_from_wide_flat_schema(tmp_path):
    path, output = tmp_path / "wide.parquet", tmp_path / "selected.parquet"
    days = [dt.date(1993, 12, 31), dt.date(1994, 1, 1), None, dt.date(1994, 12, 31), dt.date(1995, 1, 1)]
    pq.write_table(pa.table({
        "note": ["unused"] * 5,
        "value": pa.array([99, 5, 7, 8, 100], type=pa.int64()),
        "price": pa.array([Decimal("1.20")] * 5, type=pa.decimal128(15, 2)),
        "day": pa.array(days, type=pa.date32()),
        "flag": [True, False, None, True, False],
        "narrow": pa.array(range(5), type=pa.uint32()),
    }), path, row_group_size=2, use_dictionary=True,
        compression={"note": "lz4", "value": "zstd", "price": "lz4", "day": "NONE", "flag": "NONE", "narrow": "NONE"})
    for column in ("note", "price"):
        set_codec(path, column, 3)  # LZO
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path), columns=["day", "value"])
        all_values = pa.table(scan.collect())
        assert all_values.column_names == ["day", "value"]
        assert all_values.to_pydict() == {"day": days, "value": [99, 5, 7, 8, 100]}
        selected = scan.filter(qe.col("day") >= dt.date(1994, 1, 1)).filter(
            qe.col("day") < dt.date(1995, 1, 1))
        result = selected.select(qe.col("value").sum().alias("total")).collect()
        assert pa.table(result).to_pydict() == {"total": [13]}
        selected.sink_parquet(str(output))
        assert pa.table(session.scan_parquet(str(path), columns=("value", "day")).collect()).column_names == ["value", "day"]
        count_only = session.scan_parquet(str(path), columns=[])
        assert pa.table(count_only.collect()).num_rows == 5
        assert pa.table(count_only.select(qe.count_rows().alias("rows")).collect()).to_pydict() == {"rows": [5]}
        assert pa.table(session.scan_parquet(path, columns=["flag"]).collect())["flag"].to_pylist() == [
            True, False, None, True, False]
        for columns in (["note"], ["price"]):
            with pytest.raises(NotImplementedError, match="unsupported Parquet compression codec LZO"):
                session.scan_parquet(str(path), columns=columns).collect()
        with pytest.raises(NotImplementedError, match="unsupported Parquet compression codec LZO"):
            session.scan_parquet(str(path)).collect()
        for columns in (["missing"], ["value", "value"]):
            with pytest.raises(ValueError):
                session.scan_parquet(str(path), columns=columns)
        for columns in ("value", [1]):
            with pytest.raises(TypeError):
                session.scan_parquet(str(path), columns=columns)
        with pytest.raises(ValueError):
            scan.select(qe.col("price"))
    assert pq.read_table(output).to_pydict() == {"day": [days[1], days[3]], "value": [5, 8]}


@pytest.mark.parametrize("codec", ["NONE", "zstd"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("nullable", [False, True])
def test_date32_scan_and_write(tmp_path, codec, version, dictionary, nullable):
    path, output = tmp_path / "dates.parquet", tmp_path / "selected.parquet"
    dates = [dt.date(1969, 12, 31), dt.date(1994, 1, 1), None,
             dt.date(1994, 12, 31), dt.date(1995, 1, 1), dt.date(1994, 1, 1)]
    if not nullable:
        dates[2] = dt.date(1970, 1, 1)
    table = pa.Table.from_arrays([pa.array([9, 5, 7, 8, 10, 2]), pa.array(dates, type=pa.date32())],
        schema=pa.schema([pa.field("value", pa.int64(), nullable=False), pa.field("day", pa.date32(), nullable=nullable)]))
    pq.write_table(table, path, compression=codec, data_page_version=version, use_dictionary=dictionary, row_group_size=2)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        assert pa.table(scan.collect()).to_pydict() == {"day": dates, "value": [9, 5, 7, 8, 10, 2]}
        selected = scan.filter(qe.col("day") >= dt.date(1994, 1, 1)).filter(
            qe.col("day") < dt.date(1995, 1, 1))
        selected.sink_parquet(str(output), row_group_rows=2, page_rows=1)
    actual = pq.read_table(output)
    assert actual.schema.field("day").type == pa.date32()
    assert actual.schema.field("day").nullable == nullable
    assert actual.to_pydict() == {"day": [dates[1], dates[3], dates[5]], "value": [5, 8, 2]}


@pytest.mark.parametrize("dates", [[], [None, None]])
def test_date32_empty_and_all_null(tmp_path, dates):
    path = tmp_path / "empty-dates.parquet"
    pq.write_table(pa.table({"day": pa.array(dates, type=pa.date32())}), path,
                   compression="zstd", data_page_version="2.0", use_dictionary=True)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        assert pa.table(scan.collect()).to_pydict() == {"day": dates}
        result = scan.select(qe.col("day").count().alias("valid"), qe.count_rows().alias("rows")).collect()
        assert pa.table(result).to_pydict() == {"valid": [0], "rows": [len(dates)]}


def test_required_date32_stream_retention(tmp_path):
    path = tmp_path / "required-dates.parquet"
    dates = pa.array(range(131073), type=pa.int32()).cast(pa.date32())
    table = pa.Table.from_arrays([dates], schema=pa.schema([pa.field("day", pa.date32(), nullable=False)]))
    pq.write_table(table, path, use_dictionary=False, compression="NONE", row_group_size=50000,
                   max_rows_per_page=4095, data_page_size=16000)
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="256 KiB") as runtime:
        with qe.Session(runtime, query_memory_limit="128 KiB") as session:
            with session.scan_parquet(str(path)).stream(max_contexts=1) as stream:
                result = pa.RecordBatchReader.from_stream(stream).read_all()
            assert runtime.stats()["held_bytes"] > 256 * 1024
    assert result.column("day").cast(pa.int32()).to_pylist() == list(range(131073))


def test_multiply_filter_reduce_and_write(tmp_path):
    path, output = tmp_path / "prices.parquet", tmp_path / "revenue.parquet"
    pq.write_table(pa.table({"quantity": [2, None, 3, -4], "price": [7, 9, 11, 5]}), path,
                   compression="zstd", use_dictionary=True, data_page_version="2.0", row_group_size=2)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        revenue = qe.col("quantity") * qe.col("price")
        query = session.scan_parquet(str(path)).filter(revenue < 30).select(revenue.alias("revenue"))
        assert pa.table(query.collect(max_contexts=2)).to_pydict() == {"revenue": [14, -20]}
        assert pa.table(query.select(qe.col("revenue").sum().alias("total")).collect()).to_pydict() == {
            "total": [-6]}
        query.sink_parquet(str(output), row_group_rows=1, page_rows=1)
    assert pq.read_table(output).to_pydict() == {"revenue": [14, -20]}


@pytest.mark.parametrize("codec", ["NONE", "zstd"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dictionary", [False, True])
def test_scan_values_and_pruning(tmp_path, codec, version, dictionary):
    path = tmp_path / "data.parquet"
    table = pa.table({"x": [1, None, 600, 3] * 20000,
                      "y": [10, 20, 30, 40] * 20000,
                      "unused": [99] * 80000}, schema=pa.schema([
                          pa.field("x", pa.int64()),
                          pa.field("y", pa.int64(), nullable=False),
                          pa.field("unused", pa.int64())]))
    pq.write_table(table, path, compression=codec, data_page_version=version,
                   use_dictionary=dictionary, row_group_size=40001,
                   data_page_size=1024, dictionary_pagesize_limit=128)
    with make_runtime(cpu_threads=2, io_threads=2, memory_limit="32 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="8 MiB") as session:
            scan = session.scan_parquet(str(path))
            query = scan.filter(qe.col("x") < 512).select((qe.col("y") + qe.col("x")).alias("z"))
            assert pa.table(query.collect(max_contexts=3)).to_pydict() == {"z": [11, 43] * 20000}
            assert pa.table(query.collect(max_contexts=1)).to_pydict() == {"z": [11, 43] * 20000}
            totals = query.select(qe.col("z").sum().alias("sum"), qe.count_rows().alias("n"))
            assert pa.table(totals.collect(max_contexts=3)).to_pydict() == {"sum": [1080000], "n": [40000]}
            assert pa.table(scan.collect(max_contexts=3)).equals(pq.read_table(path))


def test_unused_corrupt_column_is_not_read(tmp_path):
    path = tmp_path / "pruned.parquet"
    pq.write_table(pa.table({"x": [1, 2, 3], "bad": [5, 6, 7]}), path,
                   compression="NONE", use_dictionary=False)
    metadata = pq.read_metadata(path)
    bad = metadata.row_group(0).column(1)
    with path.open("r+b") as file:
        file.seek(bad.data_page_offset)
        file.write(b"\xff" * bad.total_compressed_size)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        assert pa.table(scan.select(qe.col("x")).collect()).to_pydict() == {"x": [1, 2, 3]}
        assert pa.table(scan.select(qe.count_rows().alias("n")).collect()).to_pydict() == {"n": [3]}
        shared = scan.filter(qe.col("x") > 1)
        total = shared.select(qe.col("x").sum().alias("total"))
        count = shared.select(qe.count_rows().alias("n"))
        assert pa.table(total.join(count, how="cross").collect()).to_pydict() == {"total": [5], "n": [2]}
        with pytest.raises(ValueError):
            scan.select(qe.col("bad")).collect()
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("codec", ["NONE", "zstd"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dictionary", [False, True])
def test_hydration_selections(tmp_path, codec, version, dictionary):
    path = tmp_path / "hydration.parquet"
    x = [i % 1024 for i in range(98321)]
    y = [None if i % 7 == 0 else i * 17 - 300 for i in range(len(x))]
    table = pa.table({"x": x, "y": y}, schema=pa.schema([
        pa.field("x", pa.int64(), nullable=False), pa.field("y", pa.int64())]))
    pq.write_table(table, path, compression=codec, use_dictionary=dictionary,
                   data_page_version=version, row_group_size=40001,
                   max_rows_per_page=7011, data_page_size=65536,
                   dictionary_pagesize_limit=1024)
    with make_runtime(cpu_threads=2, memory_limit="32 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="8 MiB") as session:
            scan = session.scan_parquet(str(path))
            for limit in (0, 1, 17, 1024):
                query = scan.select(qe.col("y").alias("v"), qe.col("x").alias("k"))
                query = query.filter(qe.col("k") < limit)
                expected = [(a, b) for a, b in zip(x, y) if a < limit]
                with query.stream(max_contexts=3) as stream:
                    result = pa.RecordBatchReader.from_stream(stream).read_all()
                assert result.to_pydict() == {
                    "v": [b for a, b in expected], "k": [a for a, b in expected]}
                valid = [b for a, b in expected if b is not None]
                totals = query.select(qe.col("v").sum().alias("s"),
                                      qe.col("v").count().alias("n"),
                                      qe.count_rows().alias("rows"))
                assert pa.table(totals.collect(max_contexts=1)).to_pydict() == {
                    "s": [sum(valid) if valid else None], "n": [len(valid)],
                    "rows": [len(expected)]}
                count = query.select(qe.count_rows().alias("rows"))
                assert pa.table(count.collect(max_contexts=3)).to_pydict() == {"rows": [len(expected)]}
            # A predicate with no column dependencies still drives hydration.
            for selected in (False, True):
                result = scan.filter(qe.lit(selected)).select(qe.col("y")).collect(max_contexts=3)
                assert pa.table(result).to_pydict() == {"y": y if selected else []}


@pytest.mark.parametrize("values", [[], [None] * 100, [2**63 - 1, 1]])
def test_empty_null_overflow(tmp_path, values):
    path = tmp_path / "edge.parquet"
    pq.write_table(pa.table({"x": pa.array(values, type=pa.int64())}), path, compression="zstd", row_group_size=1)
    expected = None if not values or values[0] is None else -(2**63)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(str(path))
        assert pa.table(query.collect()).to_pydict() == {"x": values}
        assert pa.table(query.select(qe.col("x").sum().alias("s")).collect()).to_pydict() == {"s": [expected]}


def test_errors_and_budget(tmp_path):
    with make_runtime(memory_limit="2 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="1 MiB") as session:
            with pytest.raises(OSError):
                session.scan_parquet(str(tmp_path / "missing"))
            bad = tmp_path / "bad.parquet"
            bad.write_bytes(b"PAR1brokenPAR1")
            with pytest.raises(ValueError):
                session.scan_parquet(str(bad))
            pq.write_table(pa.table({"x": pa.array([0], type=pa.timestamp("ns"))}), bad, compression="zstd", use_deprecated_int96_timestamps=True)
            with pytest.raises(NotImplementedError):
                session.scan_parquet(str(bad))
            pq.write_table(pa.table({"x": pa.array([8766], type=pa.time32("ms"))}), bad)
            with pytest.raises(NotImplementedError):
                session.scan_parquet(str(bad))
            pq.write_table(pa.table({"x": range(262144)}), bad, compression="NONE", use_dictionary=False)
            with pytest.raises(qe.ResourceLimitError):
                session.scan_parquet(str(bad)).collect()
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0


def test_nested_required_field(tmp_path):
    path = tmp_path / "nested.parquet"
    inner = pa.field("x", pa.int64(), nullable=False)
    array = pa.StructArray.from_arrays([pa.array([1, 2])], fields=[inner])
    table = pa.Table.from_arrays([array], schema=pa.schema([pa.field("group", array.type, nullable=False)]))
    pq.write_table(table, path, compression="zstd")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        assert pa.table(session.scan_parquet(path).collect()).equals(table)


@pytest.mark.parametrize("codec", ["zstd", "snappy", "lz4"])
def test_decoder_allocations_share_budget(tmp_path, codec):
    path = tmp_path / "large-page.parquet"
    pq.write_table(pa.table({"x": [1] * 262144}), path, use_dictionary=False,
                   compression=codec, data_page_size=4 * 1024**2,
                   write_batch_size=262144, max_rows_per_page=262144)
    assert path.stat().st_size < 512 * 1024  # Input fits Q; the decoded page does not.
    with make_runtime(memory_limit="2 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="1 MiB") as session:
            with pytest.raises(qe.ResourceLimitError):
                session.scan_parquet(str(path)).select(qe.col("x").sum()).collect(max_contexts=1)
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0


def test_truncated_page_after_planning(tmp_path):
    path = tmp_path / "truncated.parquet"
    pq.write_table(pa.table({"x": range(1000)}), path, compression="zstd")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        # Deliberate contract violation exercises a failed positional read.
        with path.open("r+b") as file:
            file.truncate(4)
        with pytest.raises(OSError):
            scan.collect()
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_retained_stream_and_cancel(tmp_path):
    path = tmp_path / "stream.parquet"
    table = pa.table({"x": range(1048576)},
                     schema=pa.schema([pa.field("x", pa.int64(), nullable=False)]))
    pq.write_table(table, path, row_group_size=32768, max_rows_per_page=8192,
                   compression="NONE", use_dictionary=False)
    with make_runtime(cpu_threads=1, memory_limit="4 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="2 MiB") as session:
            query = session.scan_parquet(str(path)).select(qe.col("x"))
            with query.stream(max_contexts=3) as stream:
                result = pa.RecordBatchReader.from_stream(stream).read_all()
            assert runtime.stats()["held_bytes"] > 4 * 1024**2
            assert runtime.stats()["working_live_bytes"] == 0
            assert result["x"].to_pylist() == list(range(1048576))
            del result
            gc.collect()
            stream = query.stream(max_contexts=3)
            first = next(stream)
            session.cancel()
            with pytest.raises(qe.CancelledError):
                next(stream)
            stream.close()
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
        runtime.close()
        assert pa.record_batch(first)["x"].to_pylist() == list(range(8192))


@pytest.mark.parametrize("read_all", [False, True])
@pytest.mark.parametrize("aliases", [False, True])
@pytest.mark.parametrize("group_rows", [131072, 32768])
def test_wide_projection_stream_retains_all_output(tmp_path, read_all, aliases, group_rows):
    path = tmp_path / "wide-output.parquet"
    source = pa.table({"x": range(131072)},
                      schema=pa.schema([pa.field("x", pa.int64(), nullable=False)]))
    pq.write_table(source, path, compression="NONE", use_dictionary=False,
                   row_group_size=group_rows,
                   data_page_size=2 * 1024**2 if aliases else 128 * 1024,
                   max_rows_per_page=131072 if aliases else 20000,
                   write_batch_size=131072 if aliases else 1024)
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="16 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="8 MiB") as session:
            query = session.scan_parquet(str(path)).select(
                *((qe.col("x") if aliases else qe.col("x") + c).alias(f"v{c}")
                  for c in range(1, 57)))
            with query.stream(max_contexts=1) as stream:
                if read_all:
                    result = pa.RecordBatchReader.from_stream(stream).read_all()
                else:
                    kept = list(stream)
                    result = pa.Table.from_batches([pa.record_batch(batch) for batch in kept])
            if aliases:
                assert runtime.stats()["held_bytes"] < 2 * 1024**2
            else:
                assert runtime.stats()["held_bytes"] > 16 * 1024**2
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
    path.unlink()
    assert result.num_rows == 131072 and result.num_columns == 56
    first, last = result.column(0), result.column(55)
    assert first.null_count == last.null_count == 0
    assert (first[0].as_py(), first[-1].as_py()) == ((0, 131071) if aliases else (1, 131072))
    assert (last[0].as_py(), last[-1].as_py()) == ((0, 131071) if aliases else (56, 131127))
    assert pc.sum(first).as_py() == (8589869056 if aliases else 8590000128)
    assert pc.sum(last).as_py() == (8589869056 if aliases else 8597209088)
    assert first.to_pylist() == list(range(0 if aliases else 1, 131072 if aliases else 131073))
    assert last.to_pylist() == list(range(0 if aliases else 56, 131072 if aliases else 131128))


@pytest.mark.parametrize("read_all", [False, True])
def test_single_large_row_group_with_small_working_budget(tmp_path, read_all):
    path = tmp_path / "bounded.parquet"
    rows = 262144
    expected = pa.table({"x": range(rows),
                         "y": [None if i % 3 else -i for i in range(rows)]},
                        schema=pa.schema([pa.field("x", pa.int64(), nullable=False),
                                          pa.field("y", pa.int64())]))
    # The null-heavy column and required column have different page boundaries.
    pq.write_table(expected, path, compression="NONE", use_dictionary=False,
                   row_group_size=rows, data_page_size=64 * 1024,
                   write_batch_size=1024, max_rows_per_page=20000)
    assert pq.read_metadata(path).row_group(0).column(0).total_compressed_size > 2 * 1024**2
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="1536 KiB") as runtime:
        with qe.Session(runtime, query_memory_limit="1 MiB") as session:
            query = session.scan_parquet(str(path))
            with query.stream(max_contexts=1) as stream:
                if read_all:
                    result = pa.RecordBatchReader.from_stream(stream).read_all()
                else:
                    kept = list(stream)
                    result = pa.Table.from_batches([pa.record_batch(batch) for batch in kept])
            assert runtime.stats()["held_bytes"] > 1536 * 1024
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
    assert result.equals(expected)


def corrupt_data_page(path, group, column):
    chunk = pq.read_metadata(path).row_group(group).column(column)
    with path.open("r+b") as stream:
        stream.seek(chunk.data_page_offset)
        stream.write(b"\xff" * chunk.total_compressed_size)


@pytest.mark.parametrize(("values", "predicate", "expected"), [
    ([False, None, True, True, None, None], lambda x: x, [2, 3]),
    ([False, None, True, True, None, None], lambda x: ~x, [0]),
    ([False, None, True, True, None, None], lambda x: x.is_null(), [1, 4, 5]),
    ([-2**63, -1, 0, 1, 2**63-2, 2**63-1], lambda x: x >= 0, [2, 3, 4, 5]),
    ([0, 1, -2, -1, 1, 2], lambda x: (x >= 1) & (x <= 1), [1, 4]),
    ([b"\x00", b"a", b"\x80", b"\xff", None, None], lambda x: x >= b"\x80", [2, 3]),
    ([b"", b"a", None, b"a", None, None], lambda x: x.is_null(), [2, 4, 5]),
    ([dt.datetime(1969, 12, 31), dt.datetime(1969, 12, 31, 23, 59, 59, 999999),
      dt.datetime(1970, 1, 1), None, None, None], lambda x: x >= dt.datetime(1970, 1, 1), [2]),
    (["é", "ÿ", "", "abc", "è", "é"], lambda x: x.is_in(["é", "ÿ"]), [0, 1, 5]),
    ([None, None, 1, 2, 1, None], lambda x: x.is_not_null(), [2, 3, 4]),
    ([1, 2, None, 1, None, None], lambda x: x.is_null(), [2, 4, 5]),
    ([dt.date(1968, 1, 1), None, dt.date(1970, 1, 1), None, None, None],
     lambda x: x >= dt.date(1970, 1, 1), [2]),
    ([Decimal("-10.00"), Decimal("-1.00"), Decimal("0.10"), None, Decimal("1.00"), None],
     lambda x: x > Decimal("0.099"), [2, 4]),
])
def test_group_statistics_skip_filter_io(tmp_path, values, predicate, expected):
    path = tmp_path / "groups.parquet"
    pq.write_table(pa.table({"x": values, "id": range(6)}), path, row_group_size=2,
                   use_dictionary=False, compression="NONE")
    for group in range(3):
        if all(i // 2 != group for i in expected):
            corrupt_data_page(path, group, 0)
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(str(path)).filter(predicate(qe.col("x"))).select("id")
        assert pa.table(query.collect(max_contexts=3)).column("id").to_pylist() == expected
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def test_predicate_first_skips_unmatched_payload(tmp_path):
    path = tmp_path / "deferred.parquet"
    pq.write_table(pa.table({"a": [3, 4, None, 3, 2, 1], "b": [0, 0, 3, 4, 2, 0],
                             "s": ["x", "x", None, "y", "x", "yes"], "payload": list("abcdef")}),
                   path, row_group_size=2, use_dictionary=False, write_statistics=False, compression="NONE")
    corrupt_data_page(path, 0, 3)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        selected = scan.filter((qe.col("a") < qe.col("b")) | qe.col("s").starts_with("y"))
        assert pa.table(selected.select("payload").collect()).to_pydict() == {"payload": ["d", "f"]}
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def test_negated_string_conjunct_preserves_group_pruning(tmp_path):
    path = tmp_path / "negated-string.parquet"
    pq.write_table(pa.table({"s": ["ok", "no"] * 2, "id": [0, 1, 2, 3]}), path,
                   row_group_size=2, use_dictionary=False, compression="NONE")
    corrupt_data_page(path, 0, 0)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        keep = (qe.col("id") >= 2) & ~qe.col("s").starts_with("n")
        assert pa.table(scan.filter(keep).select("id").collect()).to_pydict() == {"id": [2]}


@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("width", [pa.int32(), pa.int64()])
def test_deferred_mismatched_page_boundaries(tmp_path, dictionary, width):
    import operator

    n = 66007
    a = [None if i % 31 == 0 else i % 127 - 63 for i in range(n)]
    b = [None if i % 17 == 0 else i % 101 - 50 for i in range(n)]
    names = [[None, "MAIL", "SHIP", "AIR", "RAIL"][i % 5] for i in range(n)]
    payload = [None if i % 53 == 0 else ("é" * (1 + i % 89)) for i in range(n)]
    path = tmp_path / "pages.parquet"
    pq.write_table(pa.table({"a": pa.array(a, width), "b": pa.array(b, width), "mode": names,
                             "text": payload}), path, compression="zstd", row_group_size=34001,
                   use_dictionary=["mode"] if dictionary else False, write_statistics=["b"],
                   data_page_size=4096, write_batch_size=127)
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        for compare in (operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge):
            chosen = scan.filter(qe.col("mode").is_in(["MAIL", "SHIP", None]))
            chosen = chosen.filter(compare(qe.col("a"), qe.col("b"))).select("mode", "text")
            result = pa.table(chosen.collect(max_contexts=3))
            keep = [i for i in range(n) if names[i] in ("MAIL", "SHIP") and
                    a[i] is not None and b[i] is not None and compare(a[i], b[i])]
            assert result.to_pydict() == {"mode": [names[i] for i in keep], "text": [payload[i] for i in keep]}
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def test_nan_is_not_pruned_by_finite_bounds(tmp_path):
    path = tmp_path / "floats.parquet"
    pq.write_table(pa.table({"x": [float("nan"), 1., None, 1.], "id": range(4)}), path, compression="NONE")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        assert pa.table(scan.filter(qe.col("x") != 1.).select("id").collect()).to_pydict() == {"id": [0]}


def test_impossible_intersection_without_statistics(tmp_path):
    path = tmp_path / "intersection.parquet"
    pq.write_table(pa.table({"x": [-10, 10]}), path, use_dictionary=False, write_statistics=False, compression="NONE")
    corrupt_data_page(path, 0, 0)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        x = qe.col("x")
        assert pa.table(scan.filter(x >= 2).filter(x < 2).collect()).num_rows == 0


def test_checked_filter_error_precedes_pruning(tmp_path):
    path = tmp_path / "checked.parquet"
    pq.write_table(pa.table({"x": [2**40, 0], "key": [7, 7], "s": ["run", "run"]}), path, compression="NONE")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        checked = qe.col("x").cast(qe.Type.int32) == qe.lit(0).cast(qe.Type.int32)
        no_match = qe.col("key") < 0
        with pytest.raises(ValueError):
            scan.filter(checked).filter(no_match).collect()
        with pytest.raises(ValueError):
            scan.filter(no_match & checked).collect()
        with pytest.raises(ValueError):
            scan.filter(((qe.col("s") == "skip") & no_match) & checked).collect()
        assert pa.table(scan.filter(no_match).filter(checked).collect()).num_rows == 0


@pytest.mark.parametrize("page_version", ["1.0", "2.0"])
def test_skips_compressed_payload_page_before_first_match(tmp_path, page_version):
    path = tmp_path / "skip-body.parquet"
    n = 9001
    text = [None if i % 47 == 0 else f"part name {i:05}" for i in range(n)]
    pq.write_table(pa.table({"a": range(n), "b": [n - 4] * n, "text": text}), path,
                   compression="zstd", use_dictionary=False, write_statistics=False,
                   data_page_version=page_version, max_rows_per_page=100, write_batch_size=100)
    chunk = pq.read_metadata(path).row_group(0).column(2)
    with path.open("r+b") as f:
        f.seek(chunk.data_page_offset)
        encoded = f.read(chunk.total_compressed_size)
        frame = encoded.index(b"\x28\xb5\x2f\xfd")
        f.seek(chunk.data_page_offset + frame)
        f.write(b"\xff" * 4)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        with pytest.raises(ValueError):
            scan.select("text").collect()
        query = scan.filter(qe.col("a") > qe.col("b")).select("text")
        assert pa.table(query.collect()).to_pydict() == {"text": text[-3:]}
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def test_decimal_dictionary_falls_back_to_full_width_plain(tmp_path):
    path = tmp_path / "decimal-widths.parquet"
    values = [Decimal(i % 3) for i in range(16000)] + [Decimal(2**40 + i) for i in range(8000)]
    pq.write_table(pa.table({"d": pa.array(values, type=pa.decimal128(18, 0))}), path,
                   store_decimal_as_integer=True, row_group_size=16000, use_dictionary=True,
                   dictionary_pagesize_limit=128, write_batch_size=100, data_page_size=4096,
                   compression="zstd")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        assert pa.table(scan.collect()).column("d").to_pylist() == values
        keep = scan.filter(qe.col("d") >= Decimal(2**40))
        assert pa.table(keep.collect()).column("d").to_pylist() == values[16000:]


@pytest.mark.parametrize("dictionary", [False, True, ["mode"]])
def test_scan_string_conjuncts(tmp_path, dictionary):
    path = tmp_path / "string-predicates.parquet"
    n = 17003
    mode = [None if i % 17 == 0 else "mode%03d" % (i % 123) for i in range(n)]
    flag = [None if i % 7 == 0 else ("skip" if i % 3 else "keep") for i in range(n)]
    pq.write_table(pa.table({"mode": mode, "flag": flag, "id": range(n)}), path,
                   use_dictionary=dictionary, compression="NONE", row_group_size=9001,
                   write_statistics=False, max_rows_per_page=317)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime, query_memory_limit="4 MiB") as session:
        scan = session.scan_parquet(str(path))
        m, f = qe.col("mode"), qe.col("flag")
        cases = [(m == "mode031", lambda s: s == "mode031"),
                 (m != "mode092", lambda s: s != "mode092"),
                 (m.is_in(["mode031", "mode092", None]), lambda s: s in ("mode031", "mode092")),
                 (~m.is_in(["mode031", None]), lambda s: False),
                 (m.starts_with("mode1"), lambda s: s.startswith("mode1")),
                 (m.ends_with("7"), lambda s: s.endswith("7")),
                 (m.contains("01"), lambda s: "01" in s),
                 (~m.like("mode_2%"), lambda s: s[5] != "2")]
        for expr, match in cases:
            chosen = [i for i in range(n) if mode[i] is not None and match(mode[i]) and flag[i] == "keep"]
            query = scan.filter(expr & (f == "keep")).select("mode", "flag", "id")
            assert pa.table(query.collect(max_contexts=2)).to_pydict() == {
                "mode": [mode[i] for i in chosen], "flag": [flag[i] for i in chosen], "id": chosen}


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("string_type", [pa.string(), pa.large_string()])
def test_empty_string_filters_across_pages(tmp_path, version, dictionary, string_type):
    path = tmp_path / "empty.parquet"
    strings = ["", "a", None, "雪", "", "\x00", "ab", None, "", "b"]
    table = pa.table({"s": pa.array(strings, string_type), "id": range(10)})
    # A tiny dictionary forces a switch to PLAIN within each row group.
    pq.write_table(table, path, use_dictionary=["s"] if dictionary else False,
                   dictionary_pagesize_limit=1, write_batch_size=2, max_rows_per_page=3,
                   row_group_size=5, compression="zstd", data_page_version=version,
                   write_statistics=False)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        s = qe.col("s")
        for predicate, rows in [
            (s != "", [1, 3, 5, 6, 9]),
            (qe.lit("") == s, [0, 4, 8]),
            (~(s != ""), [0, 4, 8]),
            (~(qe.lit("") == s) & s.ends_with("b"), [6, 9]),
        ]:
            selected = scan.filter(predicate)
            assert pa.table(selected.select("s", "id").collect()).equals(table.take(rows))
            assert pa.table(selected.select("id").collect())["id"].to_pylist() == rows


def test_plain_empty_filter_intersects_literal_mask(tmp_path):
    # Exercise an empty mask word, a hit at the high bit, and a partial word.
    path = tmp_path / "masks.parquet"
    table = pa.table({"a": ["-"] * 64 + ["hit"] * 65,
                      "s": ["x"] * 64 + [""] * 63 + ["雪", "last"], "id": range(129)})
    pq.write_table(table, path, use_dictionary=False, write_statistics=False)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        match = qe.col("a").contains("hit") & (qe.col("s") != "")
        assert pa.table(scan.filter(match).collect()).equals(table.take([127, 128]))
        match = (qe.col("s") == "") & ~qe.col("a").contains("-")
        assert pa.table(scan.filter(match).select("id").collect())["id"].to_pylist() == list(range(64, 127))


def test_plain_search_does_not_match_encoded_lengths(tmp_path):
    path = tmp_path / "boundaries.parquet"
    # The length between 'a' and 'b' makes the needle appear across two
    # encoded rows. Only occurrences entirely inside a value count.
    needle = "a\x01\x00\x00\x00b"
    values = ["a", "b", needle, "a", "b", "ab", "", "ab" * 64 + "雪"] * 19
    pq.write_table(pa.table({"s": values}), path, compression="NONE",
                   use_dictionary=False, write_statistics=False)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        s = qe.col("s")
        for part in [needle, "b", "\x00", "ab", "a", "bb", "b雪"]:
            for match in [s.contains(part), s.like(f"%%{part}%%")]:
                for negate in [False, True]:
                    result = scan.filter(~match if negate else match).select("s").collect()
                    assert pa.table(result)["s"].to_pylist() == [v for v in values if (part in v) != negate]


@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("length,error", [(0xffffffff, "truncated PLAIN string"), (6, "trailing PLAIN string data")])
def test_plain_search_validates_nonmatching_values(tmp_path, dictionary, length, error):
    path = tmp_path / "invalid.parquet"
    pq.write_table(pa.table({"s": ["ok", "damaged"]}), path, compression="NONE",
                   use_dictionary=dictionary, write_statistics=False)
    data = bytearray(path.read_bytes())
    pos = data.index(b"damaged")
    data[pos - 4:pos] = length.to_bytes(4, "little")
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for predicate in [qe.col("s").like("%missing%"), qe.col("s") == ""]:
            with pytest.raises(ValueError, match=error):
                session.scan_parquet(path).filter(predicate).collect()


@pytest.mark.parametrize("dictionary", [False, ["flag"], ["s", "flag"]])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_literal_search_across_plain_and_dictionary_pages(tmp_path, dictionary, version):
    # The payload's short pages split a filter batch across several gathers.
    # The small dictionary limit also switches the high-cardinality column to PLAIN.
    path = tmp_path / "literal.parquet"
    values = [None, "", "αxxβ", "βα", "α\x00β", "xxαβ", "α", "β", "ααβ"]
    strings = [None if s is None else f"{i}-{s}" for i, s in enumerate(values * 86)]
    flags = [None if i % 11 == 0 else "skip" if i % 5 == 0 else "ok" for i in range(len(strings))]
    payload = [f"{i}-" + "p" * 127 for i in range(len(strings))]
    table = pa.table({"s": strings, "flag": flags, "payload": payload})
    pq.write_table(table, path, row_group_size=389, write_batch_size=17, data_page_size=1024,
                   use_dictionary=dictionary, dictionary_pagesize_limit=256, compression="zstd",
                   data_page_version=version, write_statistics=False)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        s = qe.col("s")
        for predicate, match in [
            (s.like("%%α%%β%"), lambda v: "α" in v and "β" in v.split("α", 1)[1]),
            (~s.like("%α%"), lambda v: "α" not in v),
            (s.contains("α") & ~s.ends_with("α"), lambda v: "α" in v and not v.endswith("α")),
        ]:
            rows = [i for i, v in enumerate(strings) if v is not None and match(v) and flags[i] == "ok"]
            query = scan.filter(predicate & (qe.col("flag") == "ok"))
            expected = table.take(rows)
            assert pa.table(query.select("s", "flag", "payload").collect()).equals(expected)
            assert pa.table(query.select("payload").collect()).equals(expected.select(["payload"]))


@pytest.mark.parametrize("dictionary", [True, ["s"]])
def test_dictionary_conjunction_fits_without_expanding_strings(tmp_path, dictionary):
    path = tmp_path / "long-dictionary.parquet"
    text = "y" * 2048
    n = 32769
    pq.write_table(pa.table({"s": [text, "other", None] * (n // 3), "f": ["keep"] * n,
                             "id": range(n)}), path, compression="NONE", use_dictionary=dictionary,
                   row_group_size=n, write_statistics=False)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime, query_memory_limit="3 MiB") as session:
        scan = session.scan_parquet(str(path))
        query = scan.filter((qe.col("s") == text) & qe.col("f").starts_with("k")).select("id")
        assert pa.table(query.collect(max_contexts=1)).column("id").to_pylist() == list(range(0, n, 3))


def test_filtered_scan_channel_keeps_row_order_at_limit(tmp_path):
    path = tmp_path / "ordered-filter.parquet"
    ids = list(range(100003))
    flags = ["keep" if i % 5 else "drop" for i in ids]
    pq.write_table(pa.table({"flag": flags, "id": ids, "k": [i % 3 for i in ids]}), path, row_group_size=16001,
                   max_rows_per_page=2001, use_dictionary=["flag"], compression="zstd")
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime, query_memory_limit="8 MiB") as session:
        scan = session.scan_parquet(str(path))
        keys = session.from_arrow(pa.record_batch({"k": [1, 2]}))
        selected = scan.filter(qe.col("flag") == "keep").select("id", "k")
        plan = selected.join(keys, "k", how="semi").limit(37119).select("id")
        with plan.stream(max_contexts=4) as stream:
            result = pa.RecordBatchReader.from_stream(stream).read_all()
        assert result.column("id").to_pylist() == [i for i in ids if i % 5 and i % 3][:37119]
        assert runtime.stats()["working_live_bytes"] == 0


def test_filter_same_dictionary_column_twice(tmp_path):
    path = tmp_path / "repeated-column.parquet"
    long = "a" * 2048
    strings = [long, "ab", "", None] * 8193
    pq.write_table(pa.table({"s": strings, "id": range(len(strings))}), path,
                   compression="NONE", use_dictionary=["s"], write_statistics=False)
    with make_runtime() as runtime, qe.Session(runtime, query_memory_limit="3 MiB") as session:
        s = qe.col("s")
        selected = session.scan_parquet(str(path)).filter(s.starts_with("a") & ~s.ends_with("b"))
        assert pa.table(selected.select("id").collect()).column("id").to_pylist() == list(range(0, len(strings), 4))


@pytest.mark.parametrize("threads", [1, 8])
def test_join_intersects_dictionary_conjuncts_before_payload(tmp_path, threads):
    path = tmp_path / "join-predicates.parquet"
    pq.write_table(pa.table({
        "key": [2, 4, 6, 9, 7, 4, None, 7],
        "mode": ["AIR", "ROAD", "RAIL", "AIR", "AIR", "AIR", "AIR", "AIR"],
        "flag": ["yes", "yes", "yes", "no", "yes", None, "yes", "yes"],
        "payload": list(range(8)),
    }), path, row_group_size=4, use_dictionary=["mode", "flag"], compression="NONE")
    # The first group passes the join's min/max test. Different rows pass
    # the build-key and string predicates, so its payload must stay unread.
    corrupt_data_page(path, 0, 3)
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        selected = scan.filter(qe.col("mode").starts_with("A") & (qe.col("flag") == "yes"))
        build = session.from_arrow(pa.record_batch({"key": [4, 7]}))
        query = selected.join(build, "key", how="semi").select("payload")
        assert pa.table(query.collect(max_contexts=threads)).column("payload").to_pylist() == [4, 7]


@pytest.mark.parametrize("threads", [1, 8])
def test_join_intersects_range_and_column_pair_at_mask_tail(tmp_path, threads):
    path = tmp_path / "join-ranges.parquet"
    n = 1031
    keys = [None if i % 17 == 0 else i % 11 for i in range(n)]
    lefts = [None if i % 19 == 0 else i % 7 for i in range(n)]
    rights = [(i // 7) % 8 for i in range(n)]
    pq.write_table(pa.table({"k": keys, "a": pa.array(lefts, pa.int32()),
                             "b": pa.array(rights, pa.int32()), "i": range(n)}),
                   path, row_group_size=129, compression="zstd")
    expected = [i for i in range(n) if keys[i] in (0, 3, 8)
                and lefts[i] is not None and 1 < lefts[i] < rights[i]]
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        scan = (session.scan_parquet(str(path))
                .filter(qe.col("a") > qe.lit(1).cast(qe.Type.int32))
                .filter(qe.col("a") < qe.col("b")))
        build = session.from_arrow(pa.record_batch({"k": [0, 3, 8]}))
        rows = pa.table(scan.join(build, "k", how="semi").select("i").collect())
        assert rows["i"].to_pylist() == expected


@pytest.mark.parametrize("threads", [1, 8])
def test_plain_strings_across_batches_and_budget(tmp_path, threads):
    values = ["", "PROMO雪", "abc\x00def", "a" * 79] * 9000
    table = pa.table({"s": values, "id": range(len(values))})
    path = tmp_path / "plain.parquet"
    pq.write_table(table, path, use_dictionary=False, compression=None, row_group_size=len(values))
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.select("s").collect())["s"].to_pylist() == values
        with pytest.raises(qe.ResourceLimitError):
            scan.select("s").collect(memory_limit="64 KiB")
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
        projected = scan.filter(qe.col("id") >= len(values) - 5).select("s")
        assert pa.table(projected.collect())["s"].to_pylist() == values[-5:]


@pytest.mark.parametrize("workers", [1, 8])
def test_nested_parquet_probe_filters(tmp_path, workers):
    path = tmp_path / "probe.parquet"
    rows = pa.table({"a": [1, None, 3, 2] * 128, "b": [2, 2, 1, None] * 128})
    pq.write_table(rows, path, row_group_size=32, compression="zstd")
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        probe = session.scan_parquet(path)

        def query():
            build = session.from_arrow(pa.table({"a": [1, 1, 2, None, 3]}))
            nested = probe.join(build, "a").select(qe.col("b").alias("key"), "a")
            keys = session.from_arrow(pa.table({"key": [2, None]}))
            return nested.join(keys, "key", how="semi")

        with pytest.raises(qe.ResourceLimitError):
            query().collect(memory_limit="32 KiB")
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
        assert pa.table(query().collect())["a"].to_pylist() == [1] * 256


def test_nested_probe_preserves_throwing_residual(tmp_path):
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": [1], "v": [Decimal("9" * 38)]}), path, compression="zstd")
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        probe = session.scan_parquet(path)
        keys = session.from_arrow(pa.table({"k": [1]}))
        residual = (qe.col("v") + Decimal("1")) > Decimal("0")
        nested = probe.join(keys, "k", filter=residual)
        with pytest.raises(ValueError, match="decimal arithmetic overflow"):
            nested.join(session.from_arrow(pa.table({"k": [3]})), "k", how="semi").collect()


@pytest.mark.parametrize("workers", [1, 8])
def test_sparse_ordered_join_with_unsorted_probe_groups(tmp_path, workers):
    # Group bounds increase, but a group can move backwards and repeat keys.
    probes, expected = [], []
    for start in range(0, 8192, 32):
        lanes = [start + n for n in (7, 1, 30, 1, 0)]
        probes.extend([key * 64 for key in lanes] + [None, start * 64 + 1])
        expected.extend(value for key in lanes for value in (2 * key, 2 * key + 1))
    path = tmp_path / "sparse.parquet"
    pq.write_table(pa.table({"k": probes}), path, row_group_size=7, compression="zstd")
    keys = [i * 64 for i in range(8192) for _ in range(2)]
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        build = session.from_arrow(pa.table({"k": keys, "v": range(len(keys))}))
        result = session.scan_parquet(path).join(build, "k").collect()
        assert pa.table(result)["v"].to_pylist() == expected


@pytest.mark.parametrize("workers", [1, 8])
def test_join_preserves_narrow_decimal_payload(tmp_path, workers):
    probe = pa.table({
        "k": [2, 1, 2, 3],
        "amount": pa.array([Decimal("-3.99"), None, Decimal("1.03"), Decimal("0.00")],
                           pa.decimal128(15, 2)),
    })
    path = tmp_path / "decimal.parquet"
    pq.write_table(probe, path, compression="zstd", row_group_size=2, store_decimal_as_integer=True)
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        keys = session.from_arrow(pa.table({"k": [1, 2, 2]}))
        result = pa.table(session.scan_parquet(path).join(keys, "k").collect())
        assert result["amount"].equals(probe["amount"].take([0, 0, 1, 2, 2]))


@pytest.mark.parametrize("workers", [1, 8])
def test_exact_scan_semi_join_repeated_build_and_null_probe(tmp_path, workers):
    path = tmp_path / "semi.parquet"
    probe = pa.table({"k": [7, None, 1, 3, 8, 1] * 512, "v": range(3072)})
    pq.write_table(probe, path, row_group_size=128, compression="zstd")
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        for build_keys in ([1, None, 7, 1], list(range(9))):
            keys = session.from_arrow(pa.table({"k": build_keys}))
            kept = {k for k in build_keys if k is not None}
            indices = [i for i, k in enumerate(probe["k"].to_pylist()) if k in kept]
            retained = pa.table(scan.join(keys, "k", how="semi").stream())
            assert retained.equals(probe.take(indices))
            assert runtime.stats()["active_reserved_bytes"] == runtime.stats()["working_live_bytes"] == 0


def test_disjunction_of_string_keys_keeps_branch_conditions(tmp_path):
    path = tmp_path / "branches.parquet"
    pq.write_table(pa.table({"k": ["a", "a", "b", "c", None, "d"],
                             "v": pa.array([0, 3, 2, 4, 0, -1], pa.int32())}), path, compression="zstd")
    key, v = qe.col("k"), qe.col("v").cast(qe.Type.int64)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        choices = ((key == "a") & (v < 2)) | ((key == "b") & (v >= 2))
        assert pa.table(scan.filter((v >= 0) & choices).collect())["v"].to_pylist() == [0, 2]
        assert pa.table(scan.filter(choices | (v == -1)).collect())["v"].to_pylist() == [0, 2, -1]
        overflow = qe.lit(Decimal("9" * 38)) + Decimal(1)
        checked = ((key == "missing") & (overflow < Decimal(0))) | ((key == "absent") & (v == 0))
        with pytest.raises(ValueError, match="overflow"):
            scan.filter(checked).collect()


def test_grouped_semi_join_keeps_outer_payload_unopened(tmp_path):
    path = tmp_path / "sales.parquet"
    pq.write_table(pa.table({"k": [1, 3], "qty": [4, 5], "price": [10, 20]}), path,
                   compression={"k": "zstd", "qty": "zstd", "price": "lz4"})
    set_codec(path, "price", 3)  # LZO
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        parts = session.from_arrow(pa.table({"k": [2]}))
        sales = session.scan_parquet(path, columns=["k", "qty"])
        matched = sales.join(parts, "k", how="semi").group_by("k").agg(qe.col("qty").avg())
        outer = session.scan_parquet(path, columns=["k", "qty", "price"])
        assert outer.join(matched, "k").collect().num_rows == 0
        with pytest.raises(NotImplementedError, match="unsupported Parquet compression codec LZO"):
            outer.collect()


@pytest.mark.parametrize("replace_path", [False, pytest.param(True, marks=pytest.mark.skipif(
    sys.platform == "win32", reason="os.replace cannot replace a file another handle has open on Windows"))])
def test_grouped_semi_join_reads_each_file_projection(tmp_path, replace_path):
    path = tmp_path / "fact.parquet"
    rows = pa.table({"k": [1, 1, 2, 2, None], "qty": [0, 4, 6, 8, 10],
                     "price": [10, 20, 30, 40, 50]})
    pq.write_table(rows, path, compression="zstd")
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        groups = (session.scan_parquet(path, columns=["qty", "k"])
                  .filter(qe.col("qty") > 0)
                  .join(session.from_arrow(pa.table({"k": [1, 1, None]})), "k", how="semi")
                  .group_by("k").agg(qe.col("qty").avg().alias("avg")))
        if replace_path:
            other = tmp_path / "replacement.parquet"
            pq.write_table(pa.table({"k": [2, 1], "price": [80, 90]}), other, compression="zstd")
            other.replace(path)
        out = session.scan_parquet(path, columns=["k", "price"]).join(groups, "k").select("price", "avg")
        if replace_path:
            # The first scan was planned over the file that is gone.
            with pytest.raises(OSError, match="changed since planning"):
                out.collect()
        else:
            assert pa.table(out.collect()).to_pydict() == {"price": [10, 20], "avg": [4.0, 4.0]}


def test_nested_join_defers_later_key_in_rejected_group(tmp_path):
    path = tmp_path / "ordered.parquet"
    # Each group spans the first build key. Group three contains only misses.
    keys = [0, 1, 2, 1] * 8
    keys[12:16] = [0, 2, 2, 0]
    pq.write_table(pa.table({"k": keys, "seq": range(32)}), path, row_group_size=4,
                   use_dictionary=False, compression="zstd")
    corrupt_data_page(path, 3, 1)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        first = session.from_arrow(pa.table({"k": [1]}))
        later = session.from_arrow(pa.table({"seq": [1, 5, 13, 29, 30]}))
        matched = session.scan_parquet(path).join(first, "k", how="semi")
        rows = pa.table(matched.join(later, "seq").collect())
        assert rows["seq"].to_pylist() == [1, 5, 29]


@pytest.mark.skipif(not os.path.exists("/proc/self/io"), reason="Linux read accounting")
@pytest.mark.parametrize("workers", [1, 4])
def test_grouped_semi_join_reads_shared_columns_once(tmp_path, workers):
    path = tmp_path / "fact.parquet"
    rows = 131072
    keys = pa.array([None if i % 257 == 0 else i % 512 for i in range(rows)], pa.int32())
    pq.write_table(pa.table({"key": keys, "qty": range(rows), "price": range(rows)}), path,
                   compression="NONE", use_dictionary=False, row_group_size=8192, data_page_size=8192,
                   write_batch_size=256)

    def bytes_read():
        with open("/proc/self/io") as counters:
            return int(counters.readline().split()[1])

    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime, query_memory_limit="8 MiB") as session:
        parts = session.from_arrow(pa.table({"key": pa.array([7, None, 7, 35], pa.int32())}))
        narrow = session.scan_parquet(path, columns=["key", "qty"])
        wide = session.scan_parquet(path, columns=["price", "key", "qty"])
        groups = narrow.join(parts, "key", how="semi").group_by("key").agg(qe.col("qty").min().alias("first"))
        reference_keys = session.from_arrow(pa.table({"key": pa.array([7, 35], pa.int32())}))
        single = wide.join(reference_keys, "key", how="semi")
        query = wide.join(groups, "key")
        before = bytes_read()
        expected = pa.table(single.collect())
        one_scan = bytes_read() - before
        before = bytes_read()
        actual = pa.table(query.collect())
        joined = bytes_read() - before
        assert actual.select(expected.column_names).equals(expected)
        assert actual["first"].to_pylist() == expected["key"].to_pylist()
        assert joined < one_scan * 1.1


@pytest.mark.parametrize(("group_count", "expected_qty"), [(2, 98304), (4, 327680)])
def test_grouped_semi_join_full_batches_in_large_pages(tmp_path, group_count, expected_qty):
    path = tmp_path / "fact.parquet"
    batch_rows = 32768
    group_rows = 1 << 20
    # Only the first batch of each 8 MiB PLAIN key page matches. The 2 MiB
    # reuse allowance fits two groups of compact selections. Four require a rescan.
    keys = pa.concat_arrays([pa.repeat(7, batch_rows - 1), pa.array([127]),
                             pa.repeat(0, group_rows - batch_rows)])
    schema = pa.schema([("k", pa.int64()), ("qty", pa.int64())])
    with pq.ParquetWriter(path, schema, compression="zstd", use_dictionary=False,
                          max_rows_per_page=group_rows, data_page_size=16 << 20) as writer:
        for qty in range(1, group_count + 1):
            group = pa.table({"k": keys, "qty": pa.repeat(qty, group_rows)})
            writer.write_table(group, row_group_size=group_rows)

    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime, query_memory_limit="32 MiB") as session:
        parts = session.from_arrow(pa.table({"k": [7, 127]}))
        matched = session.scan_parquet(path).join(parts, "k", how="semi")
        groups = matched.group_by("k").agg(qe.col("qty").min().alias("minimum"))
        joined = session.scan_parquet(path).join(groups, "k")
        total = joined.select(qe.col("qty").sum().alias("qty"), qe.col("minimum").sum().alias("minimum"))
        assert pa.table(total.collect(max_contexts=1)).to_pydict() == {
            "qty": [expected_qty], "minimum": [group_count * batch_rows],
        }


@pytest.mark.parametrize("matches", [False, True])
def test_grouped_semi_join_corrupt_outer_page(tmp_path, matches):
    path = tmp_path / "fact.parquet"
    pq.write_table(pa.table({"k": [1, 73], "qty": [4, 5], "price": [10, 20]}), path,
                   compression="zstd", use_dictionary=False)
    corrupt_data_page(path, 0, 2)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        parts = session.from_arrow(pa.table({"k": [1, 73] if matches else [2, 71]}))
        narrow = session.scan_parquet(path, columns=["k", "qty"])
        groups = narrow.join(parts, "k", how="semi").group_by("k").agg(qe.col("qty").min())
        joined = session.scan_parquet(path).join(groups, "k")
        if not matches:
            assert joined.collect().num_rows == 0
        else:
            with pytest.raises(ValueError):
                joined.collect()


@pytest.mark.parametrize(("middle", "expected"), [(1, [11, 11, 13]), (None, [11, 13])])
def test_filtered_probe_waits_for_build_with_holes(tmp_path, middle, expected):
    path = tmp_path / "holes.parquet"
    pq.write_table(pa.table({"k": [1, 3, 2, 2], "flag": [1] * 4, "v": [11, 13, 1, 2]}),
                   path, row_group_size=2, use_dictionary=False, compression="zstd")
    corrupt_data_page(path, 1, 2)
    build_path = tmp_path / "keys.parquet"
    pq.write_table(pa.table({"k": [1, middle, 3], "v2": [4, 5, 6]}), build_path,
                   compression="zstd", use_dictionary=False)
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        # Count and extrema look like a full range, but the middle key is absent.
        build = session.scan_parquet(build_path)
        probe = session.scan_parquet(path).filter(qe.col("flag") == 1)
        assert pa.table(probe.join(build, "k").collect())["v"].to_pylist() == expected


@pytest.mark.parametrize("dictionary", [True, False])
@pytest.mark.parametrize("integer_type", [pa.int32(), pa.int64()])
def test_integer_membership_after_string_filter(tmp_path, dictionary, integer_type):
    # Include both signed limits, a null, a partial mask word and duplicate literals.
    low = -(1 << (integer_type.bit_width - 1))
    values = [low, low + 1, low + 63, low + 64, -1 - low, None] * 2049
    text = ["yes" if i % 7 else None if i % 5 else "no" for i in range(len(values))]
    table = pa.table({"k": pa.array(values, integer_type), "s": text, "i": range(len(values))})
    path = tmp_path / "membership.parquet"
    pq.write_table(table, path, compression="zstd", use_dictionary=dictionary, row_group_size=4093)
    members = [low, low + 63, low, None]
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        scan = session.scan_parquet(path)
        for with_text in (False, True):
            query = scan.filter(qe.col("s") == "yes") if with_text else scan
            result = query.filter(qe.col("k").is_in(members)).select("i").collect()
            assert pa.table(result)["i"].to_pylist() == [
                i for i, value in enumerate(values)
                if value is not None and value in members and (not with_text or text[i] == "yes")]


@pytest.mark.parametrize("key_type", [pa.int32(), pa.int64()])
def test_sparse_membership_intersects_only_selected_rows(tmp_path, key_type):
    n = 4099
    keys = [None if i % 19 == 0 else i % 17 - 8 for i in range(n)]
    # Vary the density in neighboring bitmap words, including the short tail.
    flags = ["keep" if i % 64 < (i // 64 % 17) else "drop" for i in range(n)]
    table = pa.table({"i": range(n), "flag": flags, "k": pa.array(keys, type=key_type)})
    path = tmp_path / "sparse.parquet"
    pq.write_table(table, path, compression="zstd", use_dictionary=["flag"], row_group_size=2077)
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        query = (session.scan_parquet(path).filter(qe.col("flag") == "keep")
                 .filter(qe.col("k").is_in([-7, 0, 5, None])).select("i"))
        assert pa.table(query.collect())["i"].to_pylist() == [
            i for i in range(n) if flags[i] == "keep" and keys[i] in (-7, 0, 5)]


@pytest.mark.parametrize("codec", ["NONE", "zstd", "snappy", "lz4"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("encoding", ["PLAIN", "RLE"])
@pytest.mark.parametrize("nullable", [False, True])
def test_boolean_pages(tmp_path, codec, version, encoding, nullable):
    path = tmp_path / "flags.parquet"
    # Exercise all-null, uniform and mixed groups and end several pages mid-byte.
    flags = [None if nullable and (i < 53 or i % 11 == 0) else
             False if i < 106 else True if i < 159 else i % 5 < 2 for i in range(263)]
    schema = pa.schema([pa.field("flag", pa.bool_(), nullable=nullable),
                        pa.field("id", pa.int64(), nullable=False)])
    table = pa.Table.from_arrays([flags, range(len(flags))], schema=schema)
    pq.write_table(table, path, use_dictionary=False, data_page_version=version,
                   compression=codec, column_encoding={"flag": encoding},
                   row_group_size=53, max_rows_per_page=13, write_batch_size=13)
    encodings = pq.read_metadata(path).row_group(4).column(0).encodings
    assert ("PLAIN" in encodings) == (encoding == "PLAIN")
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.collect()).equals(table)
        flag = qe.col("flag")
        for pred, value in ((flag, True), (~flag, False), (flag.is_null(), None)):
            assert pa.table(scan.filter(pred).select("id").collect()).column(0).to_pylist() == [
                i for i, f in enumerate(flags) if f is value]
        for ids in ([3, 163, 175, 262], range(50, 252), [999]):
            selected = scan.filter(qe.col("id").is_in(list(ids))).select("flag")
            assert pa.table(selected.collect()).column(0).to_pylist() == [
                flags[i] for i in range(len(flags)) if i in ids]


@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd", "lz4_raw"])
def test_duckdb_boolean_pages(tmp_path, codec):
    import duckdb

    path = tmp_path / "duckdb.parquet"
    flags = [None, True, False, True] * 2049
    with duckdb.connect() as db:
        db.from_arrow(pa.table({"flag": flags})).write_parquet(str(path), compression=codec)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        assert pa.table(session.scan_parquet(path).collect()).column(0).to_pylist() == flags


@pytest.mark.parametrize("sql_type,values", [
    ("INTEGER", [-2**31, 2**31 - 1, -2**31, 0, None, 2**31 - 1, -5]),
    ("UINTEGER", [2**31, 0, 2**32 - 1, None, 1, 2**32 - 1, 7]),
    ("BIGINT", [-2**63, 2**63 - 1, None, -2**63, 1, 2**63 - 1, -9]),
])
def test_duckdb_delta_pages_with_wide_differences(tmp_path, sql_type, values):
    # DuckDB 2.0 packs these 32-bit columns with 33-bit deltas, which PyArrow
    # refuses. Expected values are the literals, not another reader's output.
    import duckdb

    path = tmp_path / "duckdb.parquet"
    rows = [v if v is None else v ^ (i % 5) for i in range(700) for v in values]
    source = pa.table({"pick": pa.array([i % 9 for i in range(len(rows))], pa.int32()),
                       "v": pa.array(rows, pa.uint32() if sql_type == "UINTEGER" else pa.int64())})
    with duckdb.connect(config={"threads": 1}) as db:
        db.from_arrow(source).to_view("source")
        db.execute(f"COPY (SELECT pick, v::{sql_type} AS v FROM source) TO '{path}' "
                   "(FORMAT PARQUET, PARQUET_VERSION V2, DICTIONARY_SIZE_LIMIT 9)")
    assert pq.read_metadata(path).row_group(0).column(1).encodings == ("DELTA_BINARY_PACKED",)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.collect())["v"].to_pylist() == rows
        # Filtering on another column makes the reader step over delta values.
        assert pa.table(scan.filter(qe.col("pick") == 4).select("v").collect())["v"].to_pylist() == rows[4::9]


@pytest.mark.parametrize("encoding", ["PLAIN", "RLE"])
def test_boolean_stream_across_batches(tmp_path, encoding):
    path = tmp_path / "long-page.parquet"
    flags = [None if i % 7 == 0 else i % 13 < 5 for i in range(65543)]
    source = pa.table({"flag": flags})
    pq.write_table(source, path, use_dictionary=False, column_encoding=encoding,
                   data_page_version="2.0", compression="NONE", row_group_size=65539,
                   max_rows_per_page=65539, write_batch_size=65539)
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path)
        with pytest.raises(qe.ResourceLimitError):
            query.collect(memory_limit="4 KiB")
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
        with query.stream(max_contexts=1) as stream:
            retained = pa.RecordBatchReader.from_stream(stream).read_all()
    assert retained.equals(source)


def test_date_pair_after_integer_membership(tmp_path):
    rows = range(269)
    keys = [i % 5 for i in rows]
    left = [None if i == 191 else i - 140 for i in rows]
    right = [None if i == 216 else i - 140 + (i % 3 - 1) for i in rows]
    table = pa.table({"row": rows, "key": keys, "a": pa.array(left, pa.date32()),
                      "b": pa.array(right, pa.date32())})
    path = tmp_path / "dates.parquet"
    pq.write_table(table, path, row_group_size=131)

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = (session.scan_parquet(path).filter(qe.col("key").is_in([1, 3]))
                 .filter(qe.col("a") < qe.col("b")).filter(qe.col("row") != 8).select("row"))
        assert pa.table(query.collect())["row"].to_pylist() == [
            i for i in rows if keys[i] in (1, 3) and left[i] is not None
            and right[i] is not None and left[i] < right[i] and i != 8]


def test_rejected_row_group_leaves_damaged_payload_unread(tmp_path):
    rows = 8192
    path = tmp_path / "deferred.parquet"
    values = list(range(rows))
    pq.write_table(pa.table({"x": values, "payload": values, "z": values[:rows // 2] + [-1] * (rows // 2)}),
                   path, row_group_size=rows // 2, data_page_size=2048, write_batch_size=256,
                   write_statistics=False, use_dictionary=False, compression="NONE")
    corrupt_data_page(path, 0, 1)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        selected = scan.filter(qe.col("z") < qe.col("x")).select("payload")
        assert pa.table(selected.collect(max_contexts=1)).column(0).to_pylist() == values[rows // 2:]
        with pytest.raises(ValueError):
            scan.select("payload").collect(max_contexts=1)


def test_multi_file_scan(tmp_path):
    paths = []
    expected = []
    for i, codec in enumerate(["NONE", "snappy", "gzip", "lz4", "zstd"]):
        optional = i % 2 == 1
        schema = pa.schema([pa.field("id", pa.int64(), nullable=optional),
                            pa.field("tag", pa.string(), nullable=False)])
        rows = [{"id": 10 * i + 1, "tag": "a"},
                {"id": None if optional else 10 * i + 2, "tag": "b"}]
        table = pa.Table.from_pylist(rows, schema=schema)
        if i % 2:
            table = table.select(["tag", "id"])
        path = tmp_path / f"part-{i}.parquet"
        opts = {"use_dictionary": True} if optional else {
            "use_dictionary": False, "column_encoding": {
                "id": "DELTA_BINARY_PACKED", "tag": "DELTA_BYTE_ARRAY"}}
        pq.write_table(table, path, compression=codec, row_group_size=1,
                       data_page_version="2.0" if optional else "1.0", **opts)
        paths.append(path)
        expected.extend(rows)
    empty = tmp_path / "empty.parquet"
    with pq.ParquetWriter(empty, schema):
        pass
    paths.insert(1, empty)
    empty_group = tmp_path / "empty-group.parquet"
    pq.write_table(pa.Table.from_batches([], schema=schema), empty_group)
    paths.append(empty_group)
    with make_runtime(cpu_threads=4, io_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(iter(paths))
        table = pa.table(scan.collect(max_contexts=4))
        assert table.to_pylist() == expected
        assert table.schema.field("id").nullable and not table.schema.field("tag").nullable
        selected = session.scan_parquet(paths, columns=["tag", "id"]).filter(qe.col("tag") == "a")
        assert pa.table(selected.limit(3).collect()).to_pydict() == {
            "tag": ["a"] * 3, "id": [1, 11, 21]}
        assert pa.table(scan.group_by("tag").agg(qe.count_rows().alias("n")).sort("tag").collect()
                        ).to_pydict() == {"tag": ["a", "b"], "n": [5, 5]}
        keys = session.from_arrow(pa.record_batch({"id": [31, 41]}))
        joined = scan.join(keys, on="id", how="semi").sort("id", descending=True)
        output = tmp_path / "result.parquet"
        joined.sink_parquet(output)
        assert pq.read_table(output).to_pylist() == [expected[8], expected[6]]
        assert session.scan_parquet(paths, columns=[]).collect().num_rows == 10
        assert session.scan_parquet([empty, empty_group]).collect().num_rows == 0
        with scan.stream(max_contexts=2) as stream:
            held = list(stream)
        assert sum(batch.num_rows for batch in held) == 10


def test_multi_file_schema_errors(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    pq.write_table(pa.table({"id": [1], "price": pa.array([None], pa.decimal128(9, 2))}), a)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="at least one"):
            session.scan_parquet(iter(()))
        for dtype in [pa.decimal128(9, 3), pa.decimal128(10, 2), pa.int32()]:
            pq.write_table(pa.table({"id": [2], "price": pa.array([None], dtype)}), b)
            with pytest.raises(ValueError, match="price"):
                session.scan_parquet([a, b])
            assert pa.table(session.scan_parquet([a, b], columns=["id"]).collect()
                            ).to_pydict() == {"id": [1, 2]}
        pq.write_table(pa.table({"id": [2]}), b)
        with pytest.raises(ValueError, match="price"):
            session.scan_parquet([a, b])
        with pytest.raises(ValueError, match="price"):
            session.scan_parquet([b, a])


@pytest.mark.skipif(not (os.path.isdir("/proc/self/fd") or os.path.isdir("/dev/fd")),
                    reason="requires a file descriptor directory")
def test_multi_file_descriptor_lifetime(tmp_path):
    fd_dir = "/proc/self/fd" if os.path.isdir("/proc/self/fd") else "/dev/fd"
    paths = [tmp_path / str(i) for i in range(96)]
    for i, path in enumerate(paths):
        pq.write_table(pa.table({"x": [i]}), path)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        before = len(os.listdir(fd_dir))
        query = session.scan_parquet(paths)
        assert len(os.listdir(fd_dir)) <= before + 2
        with query.stream(max_contexts=2) as stream:
            retained = next(stream)
            assert len(os.listdir(fd_dir)) <= before + 4
            session.cancel()
            with pytest.raises(qe.CancelledError):
                list(stream)
        assert retained.num_rows > 0
        assert pa.table(query.collect()).column("x").to_pylist() == list(range(96))
        assert len(os.listdir(fd_dir)) <= before + 2


def test_multi_file_skips_unreadable_pages(tmp_path):
    bad, good = tmp_path / "bad", tmp_path / "good"
    for path, keys in [(bad, [100, 101]), (good, [2, 3])]:
        pq.write_table(pa.table({"id": keys, "tag": ["b", "a"]}), path)
    # Leave the footer intact. Reading pages from the excluded file must fail.
    with bad.open("r+b") as output:
        footer_size = int.from_bytes(bad.read_bytes()[-8:-4], "little")
        output.seek(4)
        output.write(bytes(bad.stat().st_size - footer_size - 12))
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet([bad, good])
        assert session.scan_parquet([good, bad]).limit(1).collect(max_contexts=1).num_rows == 1
        with pytest.raises((ValueError, RuntimeError)):
            scan.collect()
        assert pa.table(scan.filter(qe.col("id") < 10).collect()).column("id").to_pylist() == [2, 3]
        keys = session.from_arrow(pa.record_batch({"id": [3]}))
        assert pa.table(scan.join(keys, on="id", how="semi").collect()).to_pydict() == {
            "id": [3], "tag": ["a"]}


def test_multi_file_decimal_storage(tmp_path):
    paths = [tmp_path / "int", tmp_path / "fixed"]
    values = [Decimal("-1.25"), Decimal("2.00")]
    table = pa.table({"x": pa.array(values, pa.decimal128(9, 2))})
    for i, path in enumerate(paths):
        pq.write_table(table, path, store_decimal_as_integer=i == 0)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(paths).filter(qe.col("x") < Decimal("0"))
        assert pa.table(scan.collect()).to_pydict() == {"x": values[:1] * 2}


@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd", "gzip", "lz4"])
@pytest.mark.parametrize("encoding", ["PLAIN", "RLE_DICTIONARY", "DELTA_BINARY_PACKED"])
def test_fixed_width_integer_pages(tmp_path, codec, encoding):
    import duckdb
    from test_integers import TYPES, bounds
    data = {}
    for t in TYPES:
        lo, hi = bounds(t)
        data[str(t)] = pa.array([hi, hi // 2 + 1, None, lo] * 16 + list(range(hi - 63, hi + 1)), t)
    table = pa.table(data)
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    opts = ({"use_dictionary": True} if encoding == "RLE_DICTIONARY" else
            {"use_dictionary": False, "column_encoding": encoding})
    pq.write_table(table, src, row_group_size=64, compression="none" if codec == "uncompressed" else codec,
                   data_page_size=64, write_batch_size=8, **opts)
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        q = s.scan_parquet(src)
        assert pa.table(q.collect()).equals(table)
        q.sink_parquet(dst, compression=codec, row_group_rows=64, page_rows=16)
        assert pa.table(s.scan_parquet(dst).collect()).equals(table)
    assert pq.read_table(dst).equals(table)
    with duckdb.connect(config={"threads": 1}) as db:
        assert db.read_parquet(str(dst)).to_arrow_table().equals(table)
    footer = pq.read_metadata(dst)
    assert footer.num_row_groups == 2
    for i, t in enumerate(TYPES):
        lo, hi = bounds(t)
        chunk = footer.row_group(0).column(i)
        assert chunk.physical_type == ("INT64" if t.bit_width == 64 else "INT32")
        assert (chunk.statistics.min, chunk.statistics.max, chunk.statistics.null_count) == (lo, hi, 16)
        assert chunk.has_dictionary_page
        ordered = footer.row_group(1).column(i)
        assert not ordered.has_dictionary_page and "DELTA_BINARY_PACKED" in ordered.encodings


@pytest.mark.parametrize("bits", [8, 16, 32, 64])
def test_unsigned_pruning_crosses_sign_bit(tmp_path, bits):
    t = getattr(pa, f"uint{bits}")()
    lit = getattr(qe, f"lit_uint{bits}")
    middle = 1 << (bits-1)
    values = [0, middle-1, middle, 2*middle-1]
    path = tmp_path / "ordered.parquet"
    pq.write_table(pa.table({"n": pa.array(values, t)}), path, row_group_size=1, use_dictionary=False)
    footer = pq.read_metadata(path)
    # Only the matching groups may read data pages.
    with path.open("r+b") as f:
        for i in (0, 3):
            f.seek(footer.row_group(i).column(0).data_page_offset)
            f.write(b"\xff" * 8)
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.scan_parquet(path)
        x = qe.col("n")
        out = q.filter((x >= lit(middle-1)) & (x <= lit(middle)))
        assert pa.table(out.collect())[0].to_pylist() == values[1:3]
        assert pa.table(q.filter(x.is_in(values[1:3])).collect())[0].to_pylist() == values[1:3]


@pytest.mark.parametrize("codec", ["NONE", "snappy", "zstd", "gzip", "lz4"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_byte_stream_split_physical_types(tmp_path, codec, version):
    types = [pa.float32(), pa.float64(), pa.int8(), pa.int16(), pa.int32(), pa.int64(),
             pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64(), pa.date32(), pa.timestamp("us"),
             pa.decimal128(9, 0), pa.decimal128(18, 0), pa.decimal128(38, 0)]
    n = 1603
    columns = {}
    for t in types:
        def value(i):
            if i < 257 or i % 17 == 0:
                return None
            if pa.types.is_unsigned_integer(t):
                return 2**t.bit_width - 1 - i % 123
            if pa.types.is_decimal(t):
                return (-1 if i % 2 else 1) * (10**(t.precision - 1) - i % 97)
            if pa.types.is_floating(t):
                return (i - 700) / 16
            return i % 251 - 125
        columns[str(t)] = pa.array([value(i) for i in range(n)], type=t)
    source = pa.table(columns)
    path = tmp_path / "split.parquet"
    pq.write_table(source, path, use_dictionary=False, use_byte_stream_split=True,
                   compression=codec, data_page_version=version, store_decimal_as_integer=True,
                   row_group_size=257, data_page_size=128, write_batch_size=31)
    group = pq.read_metadata(path).row_group(1)
    assert all("BYTE_STREAM_SPLIT" in group.column(i).encodings for i in range(group.num_columns))
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.collect()).equals(source)
        selected = scan.filter(qe.col("int32") == 7)
        assert pa.table(selected.collect()).equals(source.filter(pc.equal(source["int32"], 7)))


@pytest.mark.parametrize(("predicate", "expected"), [
    (lambda x: x == 0., [4, 5]), (lambda x: x != 0., [0, 1, 2, 3, 6, 7]),
    (lambda x: x < 0., [0, 1]), (lambda x: x <= 0., [0, 1, 4, 5]),
    (lambda x: x > float("inf"), [3, 6, 7]), (lambda x: x >= 2., [2, 3, 6, 7]),
    (lambda x: x == float("nan"), [3, 6, 7]), (lambda x: x != float("nan"), [0, 1, 2, 4, 5]),
    (lambda x: x.is_null(), [8, 9]), (lambda x: x.is_not_null(), list(range(8))),
])
def test_double_statistics_skip_damaged_groups(tmp_path, predicate, expected):
    import math

    path = tmp_path / "stats.parquet"
    source = pa.table({"x": [-3., -1., 2., math.nan, 0., -0., math.nan, math.nan, None, None],
                       "id": range(10)})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.from_arrow(source).sink_parquet(path, row_group_rows=2, page_rows=1)
        meta = pq.read_metadata(path)
        zero = meta.row_group(2).column(0).statistics
        assert zero and math.copysign(1., zero.min) == -1 and math.copysign(1., zero.max) == 1
        mixed = meta.row_group(1).column(0).statistics
        assert mixed.min == mixed.max == 2.
        assert not meta.row_group(3).column(0).statistics.has_min_max
        assert meta.row_group(4).column(0).statistics.null_count == 2
        for group in range(5):
            if not any(i // 2 == group for i in expected):
                with path.open("r+b") as f:
                    f.seek(meta.row_group(group).column(0).data_page_offset)
                    f.write(b"\xff" * 8)
        result = session.scan_parquet(path).filter(predicate(qe.col("x"))).select("id")
        assert pa.table(result.collect())[0].to_pylist() == expected


def test_split_fixed_decimal_widths(tmp_path):
    # Each precision selects a different FIXED_LEN_BYTE_ARRAY width, 1..16.
    precisions = [2, 4, 6, 9, 11, 14, 16, 18, 21, 23, 26, 28, 31, 33, 35, 38]
    columns = {}
    for precision in precisions:
        limit = 10**precision - 1
        columns[f"d{precision}"] = pa.array(
            [None, -limit, 0, limit] * 257, pa.decimal128(precision, 0))
    source = pa.table(columns)
    path = tmp_path / "split_decimals.parquet"
    pq.write_table(source, path, use_dictionary=False, use_byte_stream_split=True,
                   store_decimal_as_integer=False, data_page_size=1024, write_batch_size=31)
    with make_runtime() as rt, qe.Session(rt) as s:
        assert pa.table(s.scan_parquet(path).collect()).equals(source)


@pytest.mark.parametrize("codec", ["NONE", "snappy", "gzip", "lz4", "zstd"])
@pytest.mark.parametrize("encoding", ["PLAIN", "RLE_DICTIONARY", "BYTE_STREAM_SPLIT"])
def test_indexed_reads_skip_damaged_filter_and_payload(tmp_path, codec, encoding):
    n = 16384
    # A fixed-width key, a variable-width descending key, and repeating
    # payloads hit the byte-size page limit at different row boundaries.
    source = pa.table({"a": list(range(n)), "b": [f"{n-i-1:05}:" + "z" * (i % 37) for i in range(n)],
                       "payload": [str(i % 19) * (1 + i % 64) for i in range(n)]})
    path = tmp_path / "misaligned.parquet"
    options = {"use_dictionary": encoding == "RLE_DICTIONARY"}
    if encoding == "BYTE_STREAM_SPLIT":
        options["column_encoding"] = {"a": encoding}
    pq.write_table(source, path, compression=codec, write_page_index=True,
                   data_page_size=1024, write_batch_size=32, max_rows_per_page=256, **options)
    group = pq.read_metadata(path).row_group(0)
    with path.open("r+b") as f:
        for c in range(3):
            chunk = group.column(c)
            assert chunk.has_column_index and chunk.has_offset_index
            f.seek(chunk.data_page_offset)
            if codec == "gzip":
                # V1 compresses the entire body. Leave its Thrift header intact.
                prefix = f.read(min(chunk.total_compressed_size, 512))
                body = prefix.index(b"\x1f\x8b\x08")
                f.seek(chunk.data_page_offset + body)
            f.write(b"\x00" * 12)
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(str(path))
        with pytest.raises(ValueError):
            query.collect()
        lo, hi = 8001, 8103
        filtered = query.filter((qe.col("a") >= lo) & (qe.col("b") >= f"{n-hi:05}:")).select(qe.col("payload"))
        assert pa.table(filtered.collect()).to_pydict() == source.select(["payload"]).slice(lo, hi-lo).to_pydict()
        assert pa.table(filtered.limit(3).collect()).to_pydict() == source.select(["payload"]).slice(lo, 3).to_pydict()


def test_page_prefix_with_reversed_string_bounds(tmp_path):
    path = tmp_path / "prefix.parquet"
    values = [f"key-{i:04}" for i in range(256)]
    pq.write_table(pa.table({"k": values}), path, write_page_index=True, use_dictionary=False,
                   max_rows_per_page=32, write_batch_size=32)
    data = bytearray(path.read_bytes())
    chunk = pq.read_metadata(path).row_group(0).column(0)
    start = chunk.data_page_offset + chunk.total_compressed_size
    end = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    assert data.count(b"key-0032", start, end) == 1
    pos = data.index(b"key-0032", start, end)
    data[pos:pos + 8] = b"zzz-0032"
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        result = session.scan_parquet(path).filter(qe.col("k").starts_with("key-003")).collect()
        assert pa.table(result)["k"].to_pylist() == values[30:40]


def test_wide_indexed_scalar_reduction(tmp_path):
    path = tmp_path / "wide-indexed.parquet"
    unused = pa.nulls(32, type=pa.int32())
    columns = {f"unused{i}": unused for i in range(32768)}
    columns["v"] = pa.array(range(100, 132), type=pa.int64())
    columns["keep"] = pa.array([False] * 24 + [True] * 8)
    pq.write_table(pa.table(columns), path, compression="NONE", use_dictionary=False,
                   write_statistics=["v", "keep"], write_page_index=True, store_schema=False,
                   write_batch_size=8, max_rows_per_page=8)
    group = pq.read_metadata(path).row_group(0)
    with path.open("r+b") as f:
        for i in (group.num_columns - 2, group.num_columns - 1):
            chunk = group.column(i)
            assert chunk.has_column_index and chunk.has_offset_index
            f.seek(chunk.data_page_offset)
            f.write(b"\x00" * 12)

    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="128 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="64 MiB") as session:
            # Bind the full schema so execution must project the last two
            # columns. Only their fourth pages can contribute to the reduction.
            filtered = session.scan_parquet(path).filter(qe.col("keep"))
            count = qe.count_rows().alias("n")
            assert pa.table(filtered.select(count).collect()).to_pydict() == {"n": [8]}
            totals = filtered.select(count, qe.col("v").sum().alias("s"))
            # The two columns also fit under a small caller limit. Falling
            # back to the sequential scan would read the damaged pages.
            for limit in (None, "96 KiB"):
                assert pa.table(totals.collect(memory_limit=limit)).to_pydict() == {"n": [8], "s": [1020]}


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize("dtype", [pa.string(), pa.binary()])
def test_reversed_footer_bounds(tmp_path, indexed, dtype):
    path = tmp_path / "reversed.parquet"
    keys = pa.array([f"key-{i:04}" for i in range(256)], type=dtype)
    pq.write_table(pa.table({"k": keys}), path, write_page_index=indexed, use_dictionary=False,
                   max_rows_per_page=32, write_batch_size=32)
    data = path.read_bytes()
    footer = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    assert data.count(b"key-0000", footer) == 1
    path.write_bytes(data[:footer] + data[footer:].replace(b"key-0000", b"zzz-0000"))
    chunk = pq.read_metadata(path).row_group(0).column(0)
    assert chunk.has_column_index == indexed
    assert (chunk.statistics.min_raw, chunk.statistics.max_raw) == (b"zzz-0000", b"key-0255")

    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        k = qe.col("k")
        expected = keys.slice(30, 10).to_pylist()
        if pa.types.is_string(dtype):
            assert pa.table(scan.filter(k.starts_with("key-003")).collect())["k"].to_pylist() == expected
        assert pa.table(scan.filter(k == expected[0]).collect())["k"].to_pylist() == expected[:1]
        selected = scan.filter((k >= expected[0]) & (k <= expected[-1]))
        assert pa.table(selected.collect())["k"].to_pylist() == expected
        # The zero null count still rules out this group, so its damaged data is not read.
        corrupt_data_page(path, 0, 0)
        damaged = session.scan_parquet(path)
        assert pa.table(damaged.filter(k.is_null()).collect()).num_rows == 0
        with pytest.raises(ValueError):
            damaged.collect()


@pytest.mark.parametrize("indexed", [False, True])
def test_footer_prefix_prunes_disjoint_and_all_null_groups(tmp_path, indexed):
    path = tmp_path / "pruned.parquet"
    pq.write_table(pa.table({"k": ["ant", "bee", None, None]}), path,
                   row_group_size=2, write_page_index=indexed, use_dictionary=False)
    # Only the footer is usable. One group has byte bounds and the other has
    # only its null count.
    for group in range(2):
        corrupt_data_page(path, group, 0)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.filter(qe.col("k").starts_with("key-003")).collect()).num_rows == 0
        with pytest.raises(ValueError):
            scan.collect()


@pytest.mark.parametrize("dtype", [pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()])
def test_unsigned_indexed_multifile_ranges(tmp_path, dtype):
    midpoint = 1 << (dtype.bit_width - 1)
    values = [0, 1, midpoint - 1, midpoint, midpoint + 1, 2*midpoint - 1]
    paths = [str(tmp_path / f"part{i}.parquet") for i in range(2)]
    for path in paths:
        pq.write_table(pa.table({"u": pa.array(values, dtype)}), path,
                       max_rows_per_page=2, write_batch_size=2, write_page_index=True)
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.scan_parquet(paths)
        expr = (qe.col("u") < 1) | qe.col("u").is_in([midpoint, 2*midpoint - 1])
        assert pa.table(q.filter(expr).collect()).column("u").to_pylist() == [0, midpoint, 2*midpoint - 1] * 2
        assert pa.table(session.scan_parquet(paths, columns=[]).collect()).num_rows == 12


@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()])
def test_indexed_float_comparisons(tmp_path, dtype):
    import math
    values = [-10., -9., -0., +0., 4., float("nan"), 8., 9.]
    source = pa.table({"f": pa.array(values, dtype), "row": range(len(values))})
    path = tmp_path / "floats.parquet"
    pq.write_table(source, path, max_rows_per_page=2, write_batch_size=2, write_page_index=True)
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(str(path))
        for expr, expected in [(qe.col("f") == 0., [2, 3]), (qe.col("f") > 8., [5, 7]),
                               (qe.col("f") == float("nan"), [5])]:
            assert pa.table(query.filter(expr).collect()).column("row").to_pylist() == expected
        zeros = pa.table(query.filter(qe.col("f") == 0.).collect()).column("f").to_pylist()
        assert [math.copysign(1, x) for x in zeros] == [-1., 1.]


@pytest.mark.parametrize("indexed", [False, True])
def test_duckdb_copy_page_indexes(tmp_path, indexed):
    import duckdb
    path = tmp_path / "duck.parquet"
    with duckdb.connect() as conn:
        options = ", write_page_index true, data_page_size_limit 1024" if indexed else ""
        conn.execute("copy (select i as k, (17000-i)::bigint as v from range(17000) t(i)) to ? "
                     f"(format parquet, row_group_size 4096{options})", [str(path)])
        if indexed:
            # Damage a page in the surviving group of each column. The row
            # at 9001 lives later in the same group.
            doomed = conn.sql("select page_offset from parquet_page_index(?) "
                              "where row_group_id=2 and page_id=0", params=[str(path)]).fetchall()
            assert len(doomed) == 2
            with path.open("r+b") as f:
                for (offset,) in doomed:
                    f.seek(offset)
                    f.write(b"\0" * 12)
    meta = pq.read_metadata(path)
    for g in range(meta.num_row_groups):
        for c in range(meta.num_columns):
            chunk = meta.row_group(g).column(c)
            # DuckDB can omit indexes for a final single-page chunk.
            if g < meta.num_row_groups - 1 or not indexed:
                assert chunk.has_offset_index == indexed
                assert chunk.has_column_index == indexed
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.scan_parquet(str(path)).filter(qe.col("k") == 9001)
        assert pa.table(q.collect()).to_pydict() == {"k": [9001], "v": [7999]}


@pytest.mark.parametrize("missing_build_key", [False, True])
def test_grouped_probe_reuses_matching_sparse_hash_filter(tmp_path, missing_build_key):
    path = tmp_path / "fact.parquet"
    # Spread the keys far enough apart to require an approximate membership map.
    keys = [i * 1000003 for i in range(2000)]
    source = pa.table({"k": keys, "v": range(len(keys))})
    pq.write_table(source, path, row_group_size=2000, compression="zstd", use_dictionary=False)
    keep = [3, 700, 1200, 1900]
    build_keys = [keys[i] for i in keep]
    if missing_build_key:
        build_keys.insert(1, keys[500] + 1)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        build = session.from_arrow(pa.table({"k": build_keys}))
        fact = session.scan_parquet(path)
        grouped = fact.join(build, "k", how="semi").group_by("k").agg(qe.col("v").min().alias("minimum"))
        result = session.scan_parquet(path).join(grouped, "k").collect(profile=True)
        assert pa.table(result).select(["k", "v", "minimum"]).to_pydict() == {
            "k": [keys[i] for i in keep], "v": keep, "minimum": keep,
        }
        scans = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
        assert len(scans) == 2
        assert (min(op["io_bytes"] for op in scans) > 0) == missing_build_key


@pytest.mark.parametrize("codec", ["zstd", "snappy", "NONE"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("encoding", ["PLAIN", "RLE_DICTIONARY", "DELTA_BINARY_PACKED", "BYTE_STREAM_SPLIT"])
def test_payload_offset_index_after_row_filter(tmp_path, codec, version, encoding):
    path = tmp_path / "offsets.parquet"
    page_rows = 256
    n = page_rows * 16
    # Every key page spans the predicate, but only one row equals 1.
    keep = [i % 2 * 2 for i in range(n)]
    keep[9 * page_rows - 1] = 1
    nullable = version == "2.0"
    payload = [None if nullable and i % 11 == 0 else i for i in range(n)]
    schema = pa.schema([pa.field("k", pa.int32(), nullable=False), pa.field("v", pa.int32(), nullable=nullable)])
    source = pa.table({"k": keep, "v": payload}, schema=schema)
    options = {"use_dictionary": ["v"]} if encoding == "RLE_DICTIONARY" else {
        "use_dictionary": False, "column_encoding": {"v": encoding}}
    pq.write_table(source, path, max_rows_per_page=page_rows, write_batch_size=page_rows,
                   compression=codec, data_page_version=version, write_page_index=True, write_statistics=nullable, **options)
    chunk = pq.read_metadata(path).row_group(0).column(1)
    assert chunk.has_offset_index
    with path.open("r+b") as f:
        # Parsing the rejected page header would now fail.
        f.seek(chunk.data_page_offset)
        f.write(b"\x00" * 12)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime, query_memory_limit="1 MiB") as s:
        result = s.scan_parquet(path).filter(qe.col("k") == 1).select("v").collect(profile=True)
        assert pa.table(result).to_pydict() == {"v": [2303]}
        scan, = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
        assert (scan["pages_pruned"], scan["pages_total"]) == (15, 32)


def test_sparse_payload_reads_with_offset_index_only(tmp_path):
    import duckdb

    rows = 32768
    k = [i % 2 * 2 for i in range(2 * rows)]
    k[0] = k[rows - 1] = 1
    # The first match opens a payload page. The later gap starts mid-chunk.
    source = pa.table({"k": pa.array(k, pa.int32()), "v": range(2 * rows)})
    reads = []
    for indexed in [False, True]:
        path = tmp_path / f"payload-{indexed}.parquet"
        pq.write_table(source, path, use_dictionary=False, compression="NONE", row_group_size=rows,
                       max_rows_per_page=256, write_batch_size=256, write_statistics=False,
                       write_page_index=indexed)
        with duckdb.connect() as conn:
            expected = conn.execute("select v from read_parquet(?) where k = 1", [str(path)]).fetchall()
        with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
            result = session.scan_parquet(path).filter(qe.col("k") == 1).select("v").collect(profile=True)
            assert pa.table(result)["v"].to_pylist() == [row[0] for row in expected] == [0, rows - 1]
            scan, = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
            reads.append(scan["io_bytes"])
            if indexed:
                assert scan["pages_pruned"] == rows // 256 - 2
    assert reads[1] < reads[0]


def test_cancel_after_deferred_payload_read(tmp_path):
    path = tmp_path / "sparse-stream.parquet"
    group_rows = 4096
    groups = 32
    last = group_rows - 1
    keys = [0] * last + [1]
    table = pa.table({"k": pa.array(keys * groups, pa.int32()), "v": range(group_rows * groups)})
    pq.write_table(table, path, row_group_size=group_rows, max_rows_per_page=128,
                   write_batch_size=128, write_page_index=True, write_statistics=False,
                   compression="zstd", use_dictionary=["v"])
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="2 MiB") as session:
        query = session.scan_parquet(path).filter(qe.col("k") == 1).select("v")
        with query.stream(max_contexts=1) as stream:
            first = pa.record_batch(next(stream))
            session.cancel()
            with pytest.raises(qe.CancelledError):
                list(stream)
        assert first.to_pydict() == {"v": [last]}
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        expected = table.filter(pc.equal(table["k"], 1)).select(["v"])
        assert pa.table(query.collect()).equals(expected)


def test_filtered_chunk_reads_leave_rejected_payload_unread(tmp_path):
    rows = 8192
    path = tmp_path / "filtered-chunks.parquet"
    data = pa.table({"a": range(rows), "b": range(rows), "payload": range(rows)})
    pq.write_table(data, path, use_dictionary=False, compression="NONE", write_statistics=False)
    meta = pq.read_metadata(path).row_group(0)
    expected_bytes = sum(meta.column(i).total_compressed_size for i in (0, 1))
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        result = scan.filter(qe.col("a") < qe.col("b")).select("payload").collect(profile=True)
        assert result.num_rows == 0
        op, = (op for op in result.profile.operators if op["name"] == "ParquetScan")
        assert op["io_bytes"] == expected_bytes


def test_between_contradictory_ranges_skip_corrupt_pages(tmp_path):
    path = tmp_path / "between-contradictory.parquet"
    pq.write_table(
        pa.table({
            "x": pa.array([-10, 10], type=pa.int64()),
            "i32": pa.array([-10, 10], type=pa.int32()),
        }),
        path,
        use_dictionary=False,
        write_statistics=False,
        compression="NONE",
    )
    corrupt_data_page(path, 0, 0)
    corrupt_data_page(path, 0, 1)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", session.scan_parquet(str(path)))
        for sql in [
            "SELECT x FROM t WHERE x BETWEEN 10 AND 5",
            "SELECT x FROM t WHERE x BETWEEN 5 AND 10 AND x > 12",
            "SELECT x FROM t WHERE x BETWEEN 5 AND 10 AND x < 5",
            "SELECT x FROM t WHERE x BETWEEN SYMMETRIC 10 AND 5 AND x > 12",
            "SELECT i32 FROM t WHERE i32 BETWEEN 10 AND 5",
            "SELECT i32 FROM t WHERE i32 BETWEEN 1 AND 5 AND i32 > 6",
            "SELECT x FROM t WHERE x BETWEEN NULL AND 5",
            "SELECT x FROM t WHERE x BETWEEN 5 AND NULL",
            "SELECT x FROM t WHERE x BETWEEN SYMMETRIC NULL AND 5",
        ]:
            assert pa.table(session.sql(sql).collect()).num_rows == 0, sql


def test_between_nan_and_unsigned_pruning(tmp_path):
    # Float64 with NaN in group 0 only and finite values in group 1.
    fpath = tmp_path / "between-floats.parquet"
    pq.write_table(
        pa.table({
            "id": pa.array([0, 1, 2, 3], type=pa.int64()),
            "f": pa.array([float("nan"), 1.0, 10.0, 20.0], type=pa.float64()),
        }),
        fpath,
        row_group_size=2,
        write_statistics=True,
        compression="NONE",
    )
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("ft", session.scan_parquet(str(fpath)))
        res = session.sql("SELECT id FROM ft WHERE f BETWEEN 1.0 AND 2.0").collect(profile=True)
        assert pa.table(res)["id"].to_pylist() == [1]
        scan, = (op for op in res.profile.operators if op["name"] == "ParquetScan")
        assert (scan["row_groups_total"], scan["row_groups_pruned"]) == (2, 1)

        # NaN is ordered above +inf: BETWEEN 15.0 AND NaN matches both 20.0 (group 1) and NaN (group 0).
        res_nan = session.sql(
            "SELECT id FROM ft WHERE f BETWEEN 15.0 AND (0.0e0 / 0.0e0) ORDER BY id"
        ).collect(profile=True)
        assert pa.table(res_nan)["id"].to_pylist() == [0, 3]

        # Asymmetric BETWEEN NaN AND 15.0 is empty and prunes both groups.
        res_empty = session.sql(
            "SELECT id FROM ft WHERE f BETWEEN (0.0e0 / 0.0e0) AND 15.0"
        ).collect(profile=True)
        assert pa.table(res_empty).num_rows == 0
        scan, = (op for op in res_empty.profile.operators if op["name"] == "ParquetScan")
        assert (scan["row_groups_total"], scan["row_groups_pruned"]) == (2, 2)

        # Symmetric BETWEEN SYMMETRIC NaN AND 15.0 matches NaN (group 0) and 20.0 (group 1).
        res_sym = session.sql(
            "SELECT id FROM ft WHERE f BETWEEN SYMMETRIC (0.0e0 / 0.0e0) AND 15.0 ORDER BY id"
        ).collect()
        assert pa.table(res_sym)["id"].to_pylist() == [0, 3]

    # UInt64 crossing the signed 64-bit boundary.
    upath = tmp_path / "between-u64.parquet"
    lo = (1 << 63) - 10
    hi = (1 << 63) + 10
    pq.write_table(
        pa.table({
            "id": pa.array([0, 1, 2, 3], type=pa.int64()),
            "u": pa.array([1, lo, hi, hi + 100], type=pa.uint64()),
        }),
        upath,
        row_group_size=2,
        write_statistics=True,
        compression="NONE",
    )
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("ut", session.scan_parquet(str(upath)))
        res = session.sql(
            "SELECT id FROM ut WHERE u BETWEEN "
            "(CAST(9223372036854775807 AS UBIGINT) + CAST(11 AS UBIGINT)) AND "
            "(CAST(9223372036854775807 AS UBIGINT) + CAST(61 AS UBIGINT))"
        ).collect(profile=True)
        assert pa.table(res)["id"].to_pylist() == [2]
        scan, = (op for op in res.profile.operators if op["name"] == "ParquetScan")
        assert (scan["row_groups_total"], scan["row_groups_pruned"]) == (2, 1)


def test_top_down_column_pruning_through_joins_and_stages(tmp_path):
    # Every table has an unused column whose data page is corrupted; any missing
    # column prune forces ParquetScan to decode that page and fail with ValueError.
    fact_path = tmp_path / "prune_fact.parquet"
    orders_path = tmp_path / "prune_orders.parquet"
    cust_path = tmp_path / "prune_cust.parquet"

    # fact has 4 row groups: ok in [0..63], [64..127], [128..191], [192..255]
    pq.write_table(
        pa.table({
            "fk_bad": pa.array([i * 7 for i in range(256)], pa.int64()),
            "ok": pa.array(range(256), pa.int64()),
            "ck": pa.array([i % 16 for i in range(256)], pa.int64()),
            "amt": pa.array([i + 1 for i in range(256)], pa.int64()),
            "f_extra": pa.array([f"unused-{i}" for i in range(256)], pa.string()),
        }),
        fact_path,
        row_group_size=64,
        compression="zstd",
        use_dictionary=False,
        write_statistics=True,
    )
    for rg in range(4):
        corrupt_data_page(fact_path, rg, 0)
        corrupt_data_page(fact_path, rg, 4)

    pq.write_table(
        pa.table({
            "o_bad": pa.array([100, 200, 300], pa.int64()),
            "ok": pa.array([130, 140, 150], pa.int64()),
            "o_flag": pa.array([1, 2, 1], pa.int64()),
        }),
        orders_path,
        compression="zstd",
        use_dictionary=False,
        write_statistics=True,
    )
    corrupt_data_page(orders_path, 0, 0)

    pq.write_table(
        pa.table({
            "c_bad": pa.array(["bad0", "bad1"], pa.string()),
            "ck": pa.array([2, 12], pa.int64()),
            "cname": pa.array(["north", "south"], pa.string()),
        }),
        cust_path,
        compression="zstd",
        use_dictionary=False,
        write_statistics=True,
    )
    corrupt_data_page(cust_path, 0, 0)

    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        fact = s.scan_parquet(fact_path)
        orders = s.scan_parquet(orders_path)
        cust = s.scan_parquet(cust_path)

        # 1. 3-way multi-join: drops fk_bad, f_extra, o_bad, o_flag, c_bad across all scans,
        #    and runtime filters from BOTH orders (ok) and cust (ck) still reach fact.
        #    ok in {130, 140, 150} -> ck in {2, 12, 6}; cust has ck in {2, 12} -> ok in {130, 140}.
        res3 = (
            fact.join(orders, "ok")
            .join(cust, "ck")
            .group_by("cname")
            .agg(qe.col("amt").sum().alias("total"))
            .sort("cname")
            .collect(profile=True)
        )
        assert pa.table(res3).to_pydict() == {"cname": ["north", "south"], "total": [131, 141]}
        fact_scans = [op for op in res3.profile.operators if op["name"] == "ParquetScan" and op["row_groups_total"] == 4]
        assert len(fact_scans) == 1 and fact_scans[0]["row_groups_pruned"] == 3
        del res3

        # 1b. Verify outer join runtime filter traverses nested->output_columns to prune fact
        #     even when the inner join (orders) matches rows in every row group of fact.
        all_rg_orders = pa.table({"ok": pa.array([10, 70, 130, 200], pa.int64())})
        ck_fact_path = tmp_path / "prune_fact_ck.parquet"
        pq.write_table(
            pa.table({
                "fk_bad": pa.array([i * 7 for i in range(256)], pa.int64()),
                "ok": pa.array(range(256), pa.int64()),
                "ck": pa.array([i // 64 for i in range(256)], pa.int64()),
                "amt": pa.array([i + 1 for i in range(256)], pa.int64()),
            }),
            ck_fact_path,
            row_group_size=64,
            compression="zstd",
            use_dictionary=False,
            write_statistics=True,
        )
        for rg in range(4):
            corrupt_data_page(ck_fact_path, rg, 0)
        one_cust = pa.table({"ck": pa.array([2], pa.int64()), "cname": pa.array(["g2"], pa.string())})
        res_outer_rf = (
            s.scan_parquet(ck_fact_path)
            .join(s.from_arrow(all_rg_orders), "ok")
            .join(s.from_arrow(one_cust), "ck")
            .select("cname", "amt")
            .collect(profile=True)
        )
        assert pa.table(res_outer_rf).to_pydict() == {"cname": ["g2"], "amt": [131]}
        outer_rf_scan, = (op for op in res_outer_rf.profile.operators if op["name"] == "ParquetScan")
        assert (outer_rf_scan["row_groups_total"], outer_rf_scan["row_groups_pruned"]) == (4, 3)
        del res_outer_rf

        # 2. All 9 join types (unfiltered, filtered, and 0-column CountRows) prune unused corrupt columns.
        for how in ["inner", "left", "right", "full", "semi", "anti", "right_semi", "right_anti"]:
            j = fact.join(orders, "ok", how=how)
            cnt = pa.table(j.select(qe.count_rows().alias("n")).collect())["n"].to_pylist()
            expected_n = {
                "inner": 3, "left": 256, "right": 3, "full": 256,
                "semi": 3, "anti": 253, "right_semi": 3, "right_anti": 0,
            }[how]
            assert cnt == [expected_n], how

            jf = fact.join(orders, "ok", how=how, filter=qe.col("amt") + qe.col("o_flag") > 140)
            col_name = "o_flag" if how in ("right", "right_semi", "right_anti") else "amt"
            res_f = pa.table(jf.select(col_name).collect())
            expected_f = {
                "inner": [141, 151],
                "semi": [141, 151],
                "right_semi": [2, 1],
                "right_anti": [1],
                "right": [1, 2, 1],
            }
            if how in expected_f:
                assert sorted(res_f[col_name].to_pylist()) == sorted(expected_f[how]), how
            elif how == "anti":
                assert res_f.num_rows == 254
            elif how == "left":
                assert res_f.num_rows == 256
            else:
                # full outer join emits all 256 left rows plus the 1 unmatched right row (ok=130).
                assert res_f.num_rows == 257

        # Cross join where right side needs 0 columns (never reads o_bad or ok).
        cross_res = pa.table(
            fact.filter(qe.col("ok") == 130).join(orders, how="cross").select("amt").collect()
        )
        assert cross_res.to_pydict() == {"amt": [131, 131, 131]}

        # 3. Sort -> Limit -> Select (TopK fusion with unselected sort key; drops corrupt columns).
        topk = pa.table(
            fact.sort("ok", descending=True).limit(3).select("amt").collect()
        )
        assert topk.to_pydict() == {"amt": [256, 255, 254]}

        # 4. Window -> Select (both with non-key pass-through and with 0 pass-through columns).
        win_pass = pa.table(
            fact.filter(qe.col("ok") < 4)
            .window(qe.row_number().alias("rn"), partition_by=["ck"], order_by=["ok"])
            .select("amt", "rn")
            .sort("amt")
            .collect()
        )
        assert win_pass.to_pydict() == {"amt": [1, 2, 3, 4], "rn": [1, 1, 1, 1]}

        win_zero_orig = pa.table(
            fact.filter(qe.col("ok") < 3)
            .window(qe.row_number().alias("rn"), order_by=["ok"])
            .select("rn")
            .collect()
        )
        assert win_zero_orig.to_pydict() == {"rn": [1, 2, 3]}

        win_expr = pa.table(
            fact.filter(qe.col("ok") < 3)
            .window((qe.col("amt") + 1).sum().alias("s"), partition_by=["ck"], order_by=["ok"])
            .select("s")
            .sort("s")
            .collect()
        )
        assert win_expr.to_pydict() == {"s": [2, 3, 4]}

        win_unpart = pa.table(
            fact.filter(qe.col("ok") < 3)
            .window(qe.col("amt").sum().alias("tot"))
            .select("tot")
            .collect()
        )
        assert win_unpart.to_pydict() == {"tot": [6, 6, 6]}

        # 5. UnionAll -> Select drops unused corrupt columns from both branches.
        u = pa.table(
            fact.filter(qe.col("ok") == 1)
            .union_all(fact.filter(qe.col("ok") == 2))
            .select("amt")
            .sort("amt")
            .collect()
        )
        assert u.to_pydict() == {"amt": [2, 3]}

        # 6. SharedProducer over filtered Parquet scan used by two left joins with disjoint
        #    needed columns: SharedPlanner materializes one shared scan (len == 1) keeping
        #    union {ok, ck, amt} while dropping corrupt fk_bad and f_extra.
        shared = fact.filter(qe.col("ok") >= 130).filter(qe.col("ok") <= 150)
        left_b = shared.join(orders, "ok", how="left").select("ok", "ck")
        right_b = shared.join(orders, "ok", how="left").select("ok", "amt")
        shared_res = left_b.join(right_b, "ok").filter(qe.col("ok") == 140).select("ck", "amt").collect(profile=True)
        assert pa.table(shared_res).to_pydict() == {"ck": [12], "amt": [141]}
        shared_fact_scans = [
            op for op in shared_res.profile.operators if op["name"] == "ParquetScan" and op["row_groups_total"] == 4
        ]
        assert len(shared_fact_scans) == 1
        del shared_res

        # 7. Intersect keeps all comparison columns (including unselected `ok`), while pruning
        #    unused columns inside its child join.
        inter_a = fact.join(orders, "ok").select("ok", "amt")
        inter_match = fact.filter(qe.col("ok") == 140).select("ok", "amt")
        assert pa.table(inter_a.intersect(inter_match).select("amt").collect()).to_pydict() == {"amt": [141]}
        # Same selected `amt` (141) but different unselected `ok` (999): intersection must be empty.
        inter_mismatch = s.from_arrow(
            pa.table({"ok": pa.array([999], pa.int64()), "amt": pa.array([141], pa.int64())})
        )
        assert pa.table(inter_a.intersect(inter_mismatch).select("amt").collect()).to_pydict() == {"amt": []}

        # 8. ObserveCoveringRange on a pruned consecutive-key Parquet build scan where
        #    physical key index (2) exceeds the pruned output width (2).
        cov_build_path = tmp_path / "cov_build.parquet"
        pq.write_table(
            pa.table({
                "unused_bad0": pa.array([f"pad0-{i}" for i in range(256)], pa.string()),
                "unused_bad1": pa.array([f"pad1-{i}" for i in range(256)], pa.string()),
                "ok": pa.array(range(256), pa.int64()),
                "bv": pa.array([i * 10 for i in range(256)], pa.int64()),
            }),
            cov_build_path,
            row_group_size=128,
            compression="zstd",
            use_dictionary=False,
            write_statistics=True,
        )
        for rg in range(2):
            corrupt_data_page(cov_build_path, rg, 0)
            corrupt_data_page(cov_build_path, rg, 1)
        cov_res = pa.table(
            fact.filter(qe.col("ok") == 130)
            .join(s.scan_parquet(cov_build_path), "ok")
            .select("amt", "bv")
            .collect()
        )
        assert cov_res.to_pydict() == {"amt": [131], "bv": [1300]}

        # 9. SQL multi-table join over Parquet skips corrupted unused columns across all tables.
        s.register("fact", fact)
        s.register("orders", orders)
        s.register("cust", cust)
        sql_res = pa.table(
            s.sql(
                "SELECT c.cname, SUM(f.amt) AS total "
                "FROM fact f JOIN orders o ON f.ok = o.ok JOIN cust c ON f.ck = c.ck "
                "GROUP BY c.cname ORDER BY c.cname"
            ).collect()
        )
        assert sql_res.to_pydict() == {"cname": ["north", "south"], "total": [131, 141]}

        # 10. Correlated scalar subquery cardinality guard (Op::Assert) must NOT be pruned away
        #     even when the subquery result is not projected.
        s.register("tl", s.from_arrow(pa.table({"k": [1]})))
        s.register("tr", s.from_arrow(pa.table({"k": [1, 1], "v": [10, 20]})))
        with pytest.raises(ValueError, match="scalar subquery returned more than one row"):
            s.sql("SELECT 1 FROM (SELECT (SELECT v FROM tr WHERE tr.k = tl.k) AS s FROM tl) sub").collect()

        # 11. Potentially throwing expression before a join/sort boundary must still throw
        #     even when that column is not selected after the boundary.
        zero_tbl = s.from_arrow(pa.table({"k": [1], "z": [0]}))
        one_tbl = s.from_arrow(pa.table({"k": [1]}))
        with pytest.raises(ValueError):
            zero_tbl.select("k", (qe.lit(1) % qe.col("z")).alias("bad")).join(one_tbl, "k").select("k").collect()
        with pytest.raises(ValueError):
            zero_tbl.select("k", (qe.lit(1) % qe.col("z")).alias("bad")).sort("k").select("k").collect()
        assert rt.stats()["working_live_bytes"] == 0


def test_sql_cost_based_join_ordering_and_pruning(tmp_path):
    """Metadata-driven SQL join ordering, semi/anti/outer flipping, and OR leaf pushdown over Parquet."""
    n_fact = 16000
    n_orders = 4000
    n_part = 100
    modes = ["AIR", "MAIL", "RAIL", "SHIP"]

    fact_path = tmp_path / "fact.parquet"
    orders_path = tmp_path / "orders.parquet"
    part_path = tmp_path / "part.parquet"

    # Sorted by ok (fact: 16 row groups of 1000; orders: 8 row groups of 500) so row-group pruning
    # and runtime filters are directly observable in the query profile.
    pq.write_table(
        pa.table({
            "ok": pa.array([i // 4 for i in range(n_fact)], pa.int64()),
            "pk": pa.array([i % n_part for i in range(n_fact)], pa.int64()),
            "qty": pa.array([(i % 50) + 1 for i in range(n_fact)], pa.int64()),
            "mode": pa.array([modes[i % 4] for i in range(n_fact)], pa.string()),
            "amt": pa.array([i + 1 for i in range(n_fact)], pa.int64()),
        }),
        fact_path,
        row_group_size=1000,
        compression="zstd",
        write_statistics=True,
    )
    pq.write_table(
        pa.table({
            "ok": pa.array(range(n_orders), pa.int64()),
            "odate": pa.array([10000 + i for i in range(n_orders)], pa.int64()),
            "ck": pa.array([i % 200 for i in range(n_orders)], pa.int64()),
        }),
        orders_path,
        row_group_size=500,
        compression="zstd",
        write_statistics=True,
    )
    # Include pk = n_part (absent from fact) so flipped LEFT JOIN tests real unmatched NULL rows.
    n_part_rows = n_part + 1
    pq.write_table(
        pa.table({
            "pk": pa.array(range(n_part_rows), pa.int64()),
            "brand": pa.array([f"Brand#{i % 10}" for i in range(n_part_rows)], pa.string()),
            "psize": pa.array([(i % 50) + 1 for i in range(n_part_rows)], pa.int64()),
        }),
        part_path,
        row_group_size=50,
        compression="zstd",
        write_statistics=True,
    )

    with qe.Runtime(cpu_threads=2, io_threads=1, memory_limit=32 << 20) as rt, qe.Session(rt, query_memory_limit=16 << 20) as s:
        s.register("fact", s.scan_parquet(fact_path))
        s.register("orders", s.scan_parquet(orders_path))
        s.register("part", s.scan_parquet(part_path))

        # 1. Reverse-order 3-way Parquet join: fact (16k) must stay on probe side so runtime filters
        #    prune fact's row groups (orders filtered to odate < 10200 -> ok in 0..199 -> only 1 of 16 fact groups!).
        q1 = s.sql(
            "SELECT SUM(f.amt) AS total "
            "FROM part p, orders o, fact f "
            "WHERE p.pk = f.pk AND o.ok = f.ok AND o.odate < 10200 AND p.psize = 5"
        )
        res1 = q1.collect(profile=True)
        expected1 = sum(
            i + 1
            for i in range(n_fact)
            if (i // 4) < 200 and ((i % n_part) % 50) + 1 == 5
        )
        assert pa.table(res1).to_pydict() == {"total": [expected1]}
        prof1 = res1.profile.to_dict()
        joins1 = [op for op in prof1["operators"] if op["name"] == "HashJoin"]
        scans1 = [op for op in prof1["operators"] if op["name"] == "ParquetScan"]
        assert max(op["build_rows"] for op in joins1) <= 200
        assert any(op["row_groups_total"] == 16 and op["row_groups_pruned"] >= 10 for op in scans1), scans1

        # 2. Correlated EXISTS and NOT EXISTS flip to RightSemi / RightAnti and prune fact row groups.
        q_ex = s.sql(
            "SELECT COUNT(*) AS cnt FROM orders o "
            "WHERE o.odate < 10100 AND EXISTS (SELECT 1 FROM fact f WHERE f.ok = o.ok AND f.qty = 1)"
        )
        assert "right semi join" in q_ex.explain()
        res_ex = q_ex.collect(profile=True)
        expected_ex = sum(
            1
            for ok in range(100)
            if any(((4 * ok + j) % 50) + 1 == 1 for j in range(4))
        )
        assert pa.table(res_ex).to_pydict() == {"cnt": [expected_ex]}
        scans_ex = [op for op in res_ex.profile.to_dict()["operators"] if op["name"] == "ParquetScan"]
        assert any(op["row_groups_total"] == 16 and op["row_groups_pruned"] >= 10 for op in scans_ex), scans_ex

        q_nex = s.sql(
            "SELECT COUNT(*) AS cnt FROM orders o "
            "WHERE o.odate < 10100 AND NOT EXISTS (SELECT 1 FROM fact f WHERE f.ok = o.ok AND f.qty = 1)"
        )
        assert "right anti join" in q_nex.explain()
        assert pa.table(q_nex.collect()).to_pydict() == {"cnt": [100 - expected_ex]}

        # 3. Small LEFT JOIN large flips to Right join (builds 101-row part, probes fact),
        #    and preserves genuine unmatched build row pk=100 with NULL f.amt.
        q_lj = s.sql(
            "SELECT COUNT(*) AS rows_out, COUNT(f.amt) AS matched "
            "FROM part p LEFT JOIN fact f ON p.pk = f.pk AND f.ok < 50"
        )
        assert "right join" in q_lj.explain()
        res_lj = q_lj.collect(profile=True)
        matched_rows = sum(1 for i in range(n_fact) if (i // 4) < 50)
        unmatched_parts = n_part_rows - len({i % n_part for i in range(n_fact) if (i // 4) < 50})
        assert unmatched_parts == 1
        assert pa.table(res_lj).to_pydict() == {
            "rows_out": [matched_rows + unmatched_parts],
            "matched": [matched_rows],
        }
        joins_lj = [op for op in res_lj.profile.to_dict()["operators"] if op["name"] == "HashJoin"]
        assert max(op["build_rows"] for op in joins_lj) == n_part_rows
        unmatched_row = pa.table(
            s.sql("SELECT p.pk, f.amt FROM part p LEFT JOIN fact f ON p.pk = f.pk AND f.ok < 50 WHERE p.pk = 100").collect()
        ).to_pydict()
        assert unmatched_row == {"pk": [100], "amt": [None]}

        # 4. Multi-table OR (Q19 pattern): extracts common & per-arm filters onto both Parquet scans.
        #    Use Brand#0 and Brand#2 so both arms match even `i` values (where mode == 'AIR').
        q_or = s.sql(
            "SELECT SUM(f.amt) AS total FROM part p, fact f WHERE "
            "(p.pk = f.pk AND p.brand = 'Brand#0' AND p.psize <= 5 AND f.mode = 'AIR' AND f.ok < 200) OR "
            "(p.pk = f.pk AND p.brand = 'Brand#2' AND p.psize <= 5 AND f.mode = 'AIR' AND f.ok >= 3800)"
        )
        assert "cross join" not in q_or.explain()
        res_or = q_or.collect(profile=True)
        arm0 = sum(
            i + 1
            for i in range(n_fact)
            if modes[i % 4] == "AIR" and (i % n_part) % 10 == 0 and ((i % n_part) % 50) + 1 <= 5 and (i // 4) < 200
        )
        arm1 = sum(
            i + 1
            for i in range(n_fact)
            if modes[i % 4] == "AIR" and (i % n_part) % 10 == 2 and ((i % n_part) % 50) + 1 <= 5 and (i // 4) >= 3800
        )
        assert arm0 > 0 and arm1 > 0
        assert pa.table(res_or).to_pydict() == {"total": [arm0 + arm1]}
        scans_or = [op for op in res_or.profile.to_dict()["operators"] if op["name"] == "ParquetScan"]
        # Pushed `f.ok < 200 OR f.ok >= 3800` must prune interior row groups of fact!
        assert any(op["row_groups_total"] == 16 and op["row_groups_pruned"] >= 10 for op in scans_or), scans_or

        # 5. Selective IN pushdown must NOT introduce a throwing cast (timestamp[s] -> timestamp[ns])
        #    on rows that the join discards. Register as Tables so exact row counts (1 < 2) reach Pass 2.
        s.register("ts_a", pa.table({
            "k": pa.array([1, 2], pa.int64()),
            "ts": pa.array([0, 10_000_000_000], pa.timestamp("s")),
        }))
        s.register("ts_b", pa.table({"k": pa.array([1], pa.int64())}))
        s.register("ts_t", pa.table({"ts": pa.array([0], pa.timestamp("ns"))}))
        ts_res = pa.table(
            s.sql("SELECT a.k FROM ts_a a, ts_b b WHERE a.k = b.k AND a.ts IN (SELECT ts FROM ts_t)").collect()
        ).to_pydict()
        assert ts_res == {"k": [1]}

        # 6. Scaled decimal bounds and higher-scale fractional literals on Parquet must not
        #    estimate populated inputs as 0 rows and wrongly build the large side.
        from decimal import Decimal
        dec_path = tmp_path / "dec.parquet"
        pq.write_table(
            pa.table({
                "k": pa.array([i % 10 for i in range(2000)], pa.int64()),
                "d": pa.array([Decimal(f"{(i % 20) / 100:.2f}") for i in range(2000)], pa.decimal128(10, 2)),
            }),
            dec_path,
            row_group_size=500,
            write_statistics=True,
        )
        s.register("dec_big", s.scan_parquet(dec_path))
        s.register("dec_sm", pa.table({"k": pa.array([0, 1, 2, 3], pa.int64())}))
        q_dec_int = s.sql(
            "SELECT COUNT(*) AS cnt FROM dec_sm LEFT JOIN dec_big "
            "ON dec_sm.k = dec_big.k AND CAST(dec_big.k AS DECIMAL(18, 2)) > 2.50"
        )
        res_dec_int = q_dec_int.collect(profile=True)
        assert pa.table(res_dec_int).to_pydict() == {"cnt": [203]}
        assert max(op["build_rows"] for op in res_dec_int.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 4

        q_dec_frac = s.sql(
            "SELECT COUNT(*) AS cnt FROM dec_sm, dec_big "
            "WHERE dec_sm.k = dec_big.k AND dec_big.k >= 1.5 AND dec_big.k <= 2.5"
        )
        res_dec_frac = q_dec_frac.collect(profile=True)
        assert pa.table(res_dec_frac).to_pydict() == {"cnt": [200]}
        assert max(op["build_rows"] for op in res_dec_frac.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 4

        q_dec_scale = s.sql(
            "SELECT COUNT(*) AS cnt FROM dec_sm, dec_big "
            "WHERE dec_sm.k = dec_big.k AND dec_big.d >= 0.01 AND dec_big.d < 0.015"
        )
        res_dec_scale = q_dec_scale.collect(profile=True)
        assert pa.table(res_dec_scale).to_pydict() == {"cnt": [100]}
        assert max(op["build_rows"] for op in res_dec_scale.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 4

        # 7. NOT IN (..., NULL) and NOT BETWEEN SYMMETRIC with NULL yield 0 rows under 3VL,
        #    while ordinary NOT BETWEEN with a single NULL bound simplifies (`k > hi` / `k < lo`)
        #    and uses Parquet min/max stats so LEFT JOIN still flips to build the small outer.
        q_nin = s.sql(
            "SELECT COUNT(*) AS cnt FROM dec_sm LEFT JOIN dec_big "
            "ON dec_sm.k = dec_big.k AND dec_big.k NOT IN (2, NULL)"
        )
        res_nin = q_nin.collect(profile=True)
        assert pa.table(res_nin).to_pydict() == {"cnt": [4]}
        assert max(op["build_rows"] for op in res_nin.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 0

        q_nb_lo = s.sql(
            "SELECT COUNT(*) AS cnt, COUNT(dec_big.k) AS matched FROM dec_sm LEFT JOIN dec_big "
            "ON dec_sm.k = dec_big.k AND dec_big.k NOT BETWEEN NULL AND 2"
        )
        assert "right join" in q_nb_lo.explain()
        res_nb_lo = q_nb_lo.collect(profile=True)
        assert pa.table(res_nb_lo).to_pydict() == {"cnt": [203], "matched": [200]}
        assert max(op["build_rows"] for op in res_nb_lo.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 4

        q_nb_hi = s.sql(
            "SELECT COUNT(*) AS cnt, COUNT(dec_big.k) AS matched FROM dec_sm LEFT JOIN dec_big "
            "ON dec_sm.k = dec_big.k AND dec_big.k NOT BETWEEN 1 AND NULL"
        )
        assert "right join" in q_nb_hi.explain()
        res_nb_hi = q_nb_hi.collect(profile=True)
        assert pa.table(res_nb_hi).to_pydict() == {"cnt": [203], "matched": [200]}
        assert max(op["build_rows"] for op in res_nb_hi.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 4

        q_nb_sym = s.sql(
            "SELECT COUNT(*) AS cnt, COUNT(dec_big.k) AS matched FROM dec_sm LEFT JOIN dec_big "
            "ON dec_sm.k = dec_big.k AND dec_big.k NOT BETWEEN SYMMETRIC NULL AND 2"
        )
        assert "left join" in q_nb_sym.explain()
        res_nb_sym = q_nb_sym.collect(profile=True)
        assert pa.table(res_nb_sym).to_pydict() == {"cnt": [4], "matched": [0]}
        assert max(op["build_rows"] for op in res_nb_sym.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 0

        # 8. Sparse vs dense Parquet join ({0, 99} vs {0..99}), empty & all-NULL Parquet scans.
        sparse_path = tmp_path / "sparse.parquet"
        dense_path = tmp_path / "dense.parquet"
        empty_path = tmp_path / "empty.parquet"
        null_path = tmp_path / "allnull.parquet"
        pq.write_table(pa.table({"k": pa.array([0, 99], pa.int64())}), sparse_path, write_statistics=True)
        pq.write_table(pa.table({"k": pa.array(range(100), pa.int64())}), dense_path, write_statistics=True)
        pq.write_table(pa.table({"k": pa.array([], pa.int64())}), empty_path, write_statistics=True)
        pq.write_table(pa.table({"k": pa.array([None, None, None], pa.int64())}), null_path, write_statistics=True)
        s.register("pq_sparse", s.scan_parquet(sparse_path))
        s.register("pq_dense", s.scan_parquet(dense_path))
        s.register("pq_empty", s.scan_parquet(empty_path))
        s.register("pq_null", s.scan_parquet(null_path))

        res_sd = s.sql("SELECT COUNT(*) AS cnt FROM pq_sparse a, pq_dense b WHERE a.k = b.k").collect(profile=True)
        assert pa.table(res_sd).to_pydict() == {"cnt": [2]}
        assert max(op["build_rows"] for op in res_sd.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 2
        assert pa.table(s.sql("SELECT COUNT(*) AS cnt FROM pq_empty a, pq_dense b WHERE a.k = b.k").collect()).to_pydict() == {"cnt": [0]}
        assert pa.table(s.sql("SELECT COUNT(*) AS cnt FROM pq_null a, pq_dense b WHERE a.k = b.k").collect()).to_pydict() == {"cnt": [0]}

        # 9. Grouping Parquet by a constant integer column plus many distinct strings must not
        #    estimate 1 group and put the 2,000-row aggregate on the hash-join build side.
        grp_path = tmp_path / "grp_mixed.parquet"
        pq.write_table(
            pa.table({
                "const_k": pa.array([1] * 2000, pa.int64()),
                "s": pa.array([f"val-{i}" for i in range(2000)], pa.string()),
            }),
            grp_path,
            row_group_size=500,
            write_statistics=True,
        )
        s.register("pq_grp", s.scan_parquet(grp_path))
        s.register("pq_grp_sm", pa.table({"s": pa.array([f"val-{i}" for i in range(5)], pa.string())}))
        res_grp = s.sql(
            "SELECT COUNT(*) AS cnt FROM "
            "(SELECT const_k, s, COUNT(*) AS c FROM pq_grp GROUP BY const_k, s) g "
            "JOIN pq_grp_sm sm ON g.s = sm.s"
        ).collect(profile=True)
        assert pa.table(res_grp).to_pydict() == {"cnt": [5]}
        assert max(op["build_rows"] for op in res_grp.profile.to_dict()["operators"] if op["name"] == "HashJoin") == 5
        assert rt.stats()["working_live_bytes"] == 0
