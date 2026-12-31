"""Profiles follow physical work and survive the result cursor's lifetime."""
import json
import os
import re
import sys

import pyarrow as pa
import pytest

import quixote as qe


def test_operator_counts_and_exports():
    key = 'out"\\\n\x00\x1f'
    with qe.Runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(pa.record_batch({"k": [1, 1, 2, 3], "v": [1, 3, 4, 5]}))
        other = session.from_arrow(pa.record_batch({"k": [1, 2]}))
        query = q.filter(qe.col("v") > 1).join(other, on="k").group_by("k").agg(
            qe.col("v").sum().alias(key)).sort(key).limit(1)
        assert query.collect().profile is None
        prof = query.collect(profile=True).profile
    assert isinstance(prof, qe.QueryProfile)
    data = json.loads(prof.to_json())
    assert data == prof.to_dict()
    assert data["total_wall_ns"] > 0 and data["total_cpu_ns"] > 0
    assert prof.cpu_threads == 2 and prof.io_threads == 1
    ops = {op["name"]: op for op in prof.operators}
    assert (ops["Filter"]["rows_in"], ops["Filter"]["rows_out"]) == (4, 3)
    assert (ops["HashJoin"]["rows_in"], ops["HashJoin"]["rows_out"]) == (5, 2)
    join = ops["HashJoin"]
    assert (join["build_rows"], join["probe_rows"]) == (2, 3)
    phases = [span for span in prof.spans if span["operator_id"] == join["id"]]
    assert any(s["name"] == "HashJoin.Build" and s["rows"] for s in phases)
    assert any(s["name"] == "HashJoin.Probe" and s["rows"] for s in phases)
    assert (ops["GroupBy"]["rows_in"], ops["GroupBy"]["rows_out"]) == (2, 2)
    assert (ops["TopK"]["rows_in"], ops["TopK"]["rows_out"]) == (2, 1)
    ids = {op["id"] for op in prof.operators}
    assert len(ids) == len(prof.operators)
    assert sum(op["parent_id"] is None for op in prof.operators) == 1
    assert all(op["parent_id"] in ids for op in prof.operators if op["parent_id"] is not None)
    assert any(key in op["detail"] for op in prof.operators)
    summary = prof.summary()
    assert "HashJoin" in summary
    header = summary.splitlines()[1]
    assert "Row groups skipped/total" in header and "Pages skipped/total" in header
    spans = json.loads(prof.to_otel_json())["resourceSpans"][0]["scopeSpans"][0]["spans"]
    span_ids = {s["spanId"] for s in spans}
    assert len(span_ids) == len(spans)
    for span in spans:
        assert re.fullmatch("[0-9a-f]{32}", span["traceId"])
        assert re.fullmatch("[0-9a-f]{16}", span["spanId"])
        assert int(span["endTimeUnixNano"]) >= int(span["startTimeUnixNano"])
        assert span.get("parentSpanId") in span_ids or span["name"] == "Query"
        assert span["attributes"]
    events = json.loads(prof.to_chrome_trace_json())["traceEvents"]
    assert events and all(e["ph"] == "X" and e["dur"] >= 0 and e["args"] for e in events)


@pytest.mark.parametrize(("workers", "n", "limit"), [(1, 131_072, "8 MiB"), (4, 655_360, "32 MiB")])
def test_spilled_join_rebuilds_partitions_between_probes(tmp_path, workers, n, limit):
    # Keys so far apart need a hash table, which does not fit.
    build = pa.table({"k": range(0, 1000 * n, 1000)})
    keys = list(range(0, 1000 * n, 1000 * 1024))
    with qe.Runtime(cpu_threads=workers, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        join = session.from_arrow(pa.table({"k": keys})).join(session.from_arrow(build), on="k")
        result = join.collect(memory_limit=limit, profile=True)
        assert sorted(pa.table(result)["k"].to_pylist()) == keys
        profile = result.profile
    op, = (op for op in profile.operators if op["name"] == "HashJoin")
    assert (op["build_rows"], op["probe_rows"], op["rows_out"]) == (n, len(keys), len(keys))
    assert op["spill_bytes_written"] == profile.total_spilled_bytes > 0
    assert op["spill_bytes_read"] > 0 and 0 < op["spill_ns"] <= op["wall_ns"]
    assert profile.spans_dropped == 0
    timeline = profile.spans
    root, = (s for s in timeline if s["name"] == "Query")
    spans = [s for s in timeline if s["operator_id"] == op["id"]]
    builds = [s for s in spans if s["name"] == "HashJoin.Build"]
    probes = [s for s in spans if s["name"] == "HashJoin.Probe"]
    # The input gate opens once. Every build row then enters a partition
    # table after the probe input has started, followed by real lookups.
    first_probe = min(s["start_ns"] for s in probes)
    replay = [s for s in builds if s["start_ns"] >= first_probe]
    assert sum(s["rows"] for s in replay) == n
    first_build_end = min(s["end_ns"] for s in replay)
    assert sum(s["rows"] for s in probes if s["start_ns"] >= first_build_end) == len(keys)
    for name, phases in [("build_ns", builds), ("probe_ns", probes)]:
        assert op[name] == sum(s["end_ns"] - s["start_ns"] for s in phases) > 0
    assert op["build_ns"] + op["probe_ns"] <= op["wall_ns"]
    assert 0 < sum(s["cpu_ns"] for s in builds + probes) <= op["cpu_ns"] <= root["cpu_ns"]
    for thread in {s["thread_id"] for s in builds + probes}:
        phases = sorted((s["start_ns"], s["end_ns"]) for s in builds + probes if s["thread_id"] == thread)
        assert all(end <= start for (_, end), (start, _) in zip(phases, phases[1:]))


def test_shared_set_operations_and_window_have_deterministic_profiles():
    with qe.Runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session:
        values = session.from_arrow(pa.record_batch({"k": [1, 1, 2, 3] * 20_000}))  # enough for three threads
        subset = values.filter(qe.col("k") < 3)
        combined = values.intersect(subset).union_all(values.except_(subset))
        query = combined.window(qe.row_number().alias("n"), order_by=["k"])
        first = query.collect(profile=True)
        second = query.collect(profile=True)
        assert first.num_rows == second.num_rows == 3
        profiles = [result.profile.operators for result in (first, second)]
    trees = [[(op["id"], op["parent_id"], op["name"]) for op in ops] for ops in profiles]
    assert trees[0] == trees[1]
    ops = profiles[0]
    assert sum(op["parent_id"] is None for op in ops) == 1
    for op in ops:
        visited = {op["id"]}
        parent = op["parent_id"]
        while parent is not None:
            assert parent not in visited
            visited.add(parent)
            parent = ops[parent]["parent_id"]
    expected = {"Intersect": 2, "Except": 1, "Window": 3}
    for name, rows in expected.items():
        stage, = (op for op in ops if op["name"] == name)
        assert stage["rows_out"] == rows and stage["wall_ns"] > 0
    assert any(op["name"] == "UnionAll" and op["rows_out"] == 3 for op in ops)


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize("close", [True, False])
def test_stream_completion(enabled, close):
    with qe.Runtime() as rt, qe.Session(rt) as session:
        query = session.from_arrow(pa.record_batch({"x": range(100)})).limit(5)
        stream = query.stream(profile=enabled)
        assert stream.profile is None
        if close:
            stream.close()
        else:
            assert sum(b.num_rows for b in stream) == 5
        assert (stream.profile is not None) == enabled
        stream.close()
        assert (stream.profile is not None) == enabled


@pytest.mark.parametrize("consume", [True, False])
def test_exported_stream_publishes_profile(consume):
    with qe.Runtime() as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(pa.record_batch({"k": [1, 2, 3]}))
        stream = source.stream(profile=True)
        with pa.RecordBatchReader.from_stream(stream) as reader:
            assert stream.profile is None
            if consume:
                assert reader.read_all().num_rows == 3
        del reader
        profile = stream.profile
        assert profile is not None
        assert profile.total_wall_ms > 0


def test_stream_parks_workers_after_eof_with_buffered_output():
    import time

    # Three 32,768-row slices leave one batch in the channel and two in the
    # 4-slot ordered buffer after EOF; workers must park instead of spinning.
    table = pa.table({"x": list(range(65_537))})
    with qe.Runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        stream = session.from_arrow(table).select((qe.col("x") + 1).alias("y")).stream(profile=True)
        time.sleep(0.08)
        assert sum(b.num_rows for b in stream) == 65_537
        profile = stream.profile
    assert profile is not None
    assert profile.total_cpu_ms < profile.total_wall_ms


if os.environ.get("QUIXOTE_TEST_PARQUET"):
    @pytest.mark.parametrize("duplicate", [False, True])
    def test_sparse_inner_join_projects_probe_columns(tmp_path, duplicate):
        import pyarrow.parquet as pq

        path = tmp_path / "probe.parquet"
        high = (1 << 20) - 1
        probe = pa.table({"k": [0, 1 << 18, 11, high, None, 0], "payload": [1, 2, None, 4, 5, 6]})
        pq.write_table(probe, path, write_statistics=False)
        build_keys = [high, *range(11, 8 * 8191, 8), 0, None]
        if duplicate:
            build_keys.append(0)
        with qe.Runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as session:
            build = session.from_arrow(pa.table({"id": build_keys}))
            joined = session.scan_parquet(path).join(build, left_on="k", right_on="id")
            result = joined.select(qe.col("payload").alias("v")).collect(profile=True)
            assert pa.table(result)["v"].to_pylist() == ([1, 1, None, 4, 6, 6] if duplicate else [1, None, 4, 6])
            if not duplicate:
                scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
                assert scan["rows_out"] == 4

    @pytest.mark.parametrize("statistics", [True, False])
    def test_sparse_join_keys_prune_interior_groups(tmp_path, statistics):
        import pyarrow.parquet as pq

        path = tmp_path / "sparse.parquet"
        keys = [None, -10, -9, -8, 1, 2, 3, 4, 9, 10, 11, None]
        pq.write_table(pa.table({"k": keys}), path, row_group_size=4, write_statistics=statistics)
        with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
            build = session.from_arrow(pa.record_batch({"id": [-10, 10, -10]}))
            result = session.scan_parquet(path).join(build, left_on="k", right_on="id").collect(profile=True)
            assert pa.table(result)["k"].to_pylist() == [-10, -10, 10]
            scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
            assert scan["row_groups_total"] == 3
            assert scan["row_groups_pruned"] == int(statistics)

    def test_parquet_read_write_profile(tmp_path):
        import pyarrow.parquet as pq
        # Quotes and backslashes must survive the profile; Windows allows neither in a name.
        path = tmp_path / ("profile file.parquet" if sys.platform == "win32" else 'profile"\\file.parquet')
        with qe.Runtime() as rt, qe.Session(rt) as session:
            q = session.from_arrow(pa.record_batch({"x": range(24)}))
            assert q.sink_parquet(path, row_group_rows=8, page_rows=2) is None
            writer = q.sink_parquet(path, row_group_rows=8, page_rows=2, overwrite=True, profile=True)
            write = next(op for op in writer.operators if op["name"] == "ParquetWrite")
            assert write["detail"] == "zstd"
            assert write["io_bytes"] == path.stat().st_size
            assert write["rows_out"] == 24 and write["row_groups_total"] == 3
            assert pq.read_table(path).num_rows == 24
            pq.write_table(pa.table({"x": range(24)}), path, row_group_size=8,
                           max_rows_per_page=2, write_page_index=True)
            result = session.scan_parquet(path).filter(qe.col("x") > 17).collect(profile=True)
            scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
            assert result.num_rows == 6
            assert scan["row_groups_total"] == 3 and scan["row_groups_pruned"] == 2
            assert scan["pages_pruned"] == 1 and scan["pages_total"] == 4
            assert scan["io_bytes"] > 0 and scan["io_reads"] > 0 and scan["io_ns"] > 0

            # Without a page index, the build range discards two whole groups
            # and the membership mask removes the other six keys.
            pq.write_table(pa.table({"x": range(24)}), path, row_group_size=8)
            build = session.from_arrow(pa.record_batch({"x": [17, 19]}))
            matched = session.scan_parquet(path).join(build, on="x", how="semi").collect(profile=True)
            scan = next(op for op in matched.profile.operators if op["name"] == "ParquetScan")
            assert matched.num_rows == 2
            assert (scan["rows_in"], scan["rows_out"]) == (24, 2)
            assert scan["runtime_filter_rows_in"] == 24
            assert scan["runtime_filter_rows_pruned"] == 22

            pq.write_table(pa.table({"x": range(24)}), path, row_group_size=8,
                           max_rows_per_page=2, write_page_index=True)
            matched = session.scan_parquet(path).join(build, on="x", how="semi").collect(profile=True)
            scan = next(op for op in matched.profile.operators if op["name"] == "ParquetScan")
            assert scan["runtime_filter_rows_pruned"] == 22
            assert scan["runtime_filter_rows_in"] == 24
