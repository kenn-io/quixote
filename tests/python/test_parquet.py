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


@pytest.mark.parametrize("values", [[], [None] * 100, [2**63 - 1, 1]])
def test_empty_null_overflow(tmp_path, values):
    path = tmp_path / "edge.parquet"
    pq.write_table(pa.table({"x": pa.array(values, type=pa.int64())}), path, compression="zstd", row_group_size=1)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(str(path))
        assert pa.table(query.collect()).to_pydict() == {"x": values}
        total = query.select(qe.col("x").sum().alias("s"))
        if values and values[0]:
            with pytest.raises(ValueError, match="does not fit into 64 bits"):
                total.collect()
        else:
            assert pa.table(total.collect()).to_pydict() == {"s": [None]}


def test_errors_and_budget(tmp_path):
    with make_runtime(memory_limit="2 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="1 MiB") as session:
            with pytest.raises(OSError):
                session.scan_parquet(str(tmp_path / "missing"))
            bad = tmp_path / "bad.parquet"
            bad.write_bytes(b"PAR1brokenPAR1")
            with pytest.raises(ValueError):
                session.scan_parquet(str(bad))
            pq.write_table(pa.table({"x": pa.array([1], type=pa.decimal256(70))}), bad)
            with pytest.raises(NotImplementedError):
                session.scan_parquet(str(bad))
            pq.write_table(pa.table({"x": range(262144)}), bad, compression="NONE", use_dictionary=False)
            with pytest.raises(qe.ResourceLimitError):
                session.scan_parquet(str(bad)).collect()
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


def test_a_filter_that_can_fail_sees_only_what_the_others_keep(tmp_path):
    path = tmp_path / "checked.parquet"
    pq.write_table(pa.table({"x": [2**40, 0], "key": [7, 7], "s": ["run", "run"]}), path, compression="NONE")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(str(path))
        checked = qe.col("x").cast(qe.Type.int32) == qe.lit(0).cast(qe.Type.int32)
        no_match = qe.col("key") < 0
        for query in (scan.filter(checked).filter(no_match), scan.filter(no_match & checked), scan.filter(checked & no_match),
                      scan.filter(((qe.col("s") == "skip") & no_match) & checked), scan.filter(no_match).filter(checked)):
            assert pa.table(query.collect()).num_rows == 0
        for query in (scan.filter(checked).filter(~no_match), scan.filter(checked & (qe.col("s") == "run")), scan.filter(checked)):
            with pytest.raises(ValueError):
                query.collect()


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


@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd", "gzip", "lz4"])
def test_integers_from_pyarrow_and_for_other_readers(tmp_path, codec):
    import duckdb
    bounds = {pa.int8(): (-128, 127), pa.int16(): (-(2**15), 2**15 - 1), **{kind: (0, 2**kind.bit_width - 1) for kind in (pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64())}}
    data = {}
    for t, (lo, hi) in bounds.items():
        data[str(t)] = pa.array([hi, hi // 2 + 1, None, lo] * 16 + list(range(hi - 63, hi + 1)), t)
    table = pa.table(data)
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(table, src, row_group_size=64, compression="none" if codec == "uncompressed" else codec,
                   data_page_size=64, write_batch_size=8)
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
    for i, (t, (lo, hi)) in enumerate(bounds.items()):
        chunk = footer.row_group(0).column(i)
        assert chunk.physical_type == ("INT64" if t.bit_width == 64 else "INT32")
        assert (chunk.statistics.min, chunk.statistics.max, chunk.statistics.null_count) == (lo, hi, 16)
        assert chunk.has_dictionary_page
        plain = footer.row_group(1).column(i)
        assert not plain.has_dictionary_page and "PLAIN" in plain.encodings


def test_less_common_types_from_pyarrow(tmp_path):
    ticks = [0, None, 43_200_123, 86_399_999]
    columns = {f"time_{unit}": pa.array(ticks, pa.int32() if unit == "ms" else pa.int64()).cast((pa.time32 if unit == "ms" else pa.time64)(unit)) for unit in ("ms", "us", "ns")}
    columns |= {f"stamp_{unit}": pa.array([-1, None, 0, 1_790_000_000_123], pa.timestamp(unit, zone)) for unit, zone in (("ms", None), ("us", "UTC"), ("ns", None))}
    table = pa.table({**columns, "half": pa.array([1.5, None, -2.0, float("inf")], pa.float16()), "nothing": pa.nulls(4),
                      "json": pa.array(['{"a": 1}', None, '"é"', "[1, 2]"], pa.json_())})
    inside = pa.table({"list": pa.ListArray.from_arrays([0, 3, 3, 4], columns["time_ns"]), "map": pa.MapArray.from_arrays([0, 1, 1, 4], pa.array(["a", "b", "c", "d"]), columns["stamp_ms"])})
    pq.write_table(table, tmp_path / "t.parquet", version="2.6")
    pq.write_table(inside, tmp_path / "inside.parquet", version="2.6")
    # INT96, as Impala, Hive and Spark wrote it, reads as microseconds.
    pq.write_table(table.select(["stamp_ns"]), tmp_path / "int96.parquet", use_deprecated_int96_timestamps=True)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        back = session.scan_parquet(tmp_path / "t.parquet").collect().to_arrow()
        assert back.select([*columns]).equals(table.select([*columns]))
        assert back.schema.types[-3:] == [pa.float32(), pa.int32(), pa.string()] and back["json"].to_pylist() == table["json"].to_pylist()
        assert back["half"].to_pylist() == table["half"].to_pylist() and back["nothing"].null_count == 4
        assert session.scan_parquet(tmp_path / "inside.parquet").collect().to_arrow().equals(inside)
        old = session.scan_parquet(tmp_path / "int96.parquet").collect().to_arrow()["stamp_ns"]
        assert old.type == pa.timestamp("us") and old.cast(pa.int64()).to_pylist() == [-1, None, 0, 1_790_000_000]


def test_binary_as_string(tmp_path):
    texts = ["a", None, "é", ""]
    table = pa.table({"b": pa.array(texts).cast(pa.binary()), "large": pa.array(texts).cast(pa.large_binary()), "s": texts})
    paths = [tmp_path / "1.parquet", tmp_path / "2.parquet"]
    for path in paths:
        pq.write_table(table, path)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        assert session.scan_parquet(paths[0]).collect().to_arrow().equals(table)
        text = session.scan_parquet(paths[0], binary_as_string=True).collect().to_arrow()
        assert text.schema.types == [pa.string(), pa.large_string(), pa.string()] and text.to_pydict() == dict.fromkeys(table.column_names, texts)
        some = session.scan_parquet(paths, columns=["s", "b"], binary_as_string=True).filter(qe.col("b") == "é").collect()
        assert some.to_arrow().to_pydict() == {"s": ["é", "é"], "b": ["é", "é"]}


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
