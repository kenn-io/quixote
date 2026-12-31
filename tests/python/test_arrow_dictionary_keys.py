# SPDX-License-Identifier: MIT
"""Grouping Arrow streams whose batches can use different numbers for the same text."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("kind", [pa.string(), pa.large_string(), pa.binary(), pa.large_binary()])
@pytest.mark.parametrize("index", [pa.int8(), pa.uint16(), pa.int32(), pa.uint64()])
def test_group_keys_are_values_across_batches(kind, index):
    # The two slices share buffers. Entry 0 means a different thing in the second slice.
    a, b = (b"a", b"b") if pa.types.is_binary(kind) or pa.types.is_large_binary(kind) else ("a", "b")
    values = pa.array([b, a, a, None, b], kind)

    def part(first, codes):
        return pa.DictionaryArray.from_arrays(pa.array([0, *codes, 0], index).slice(1, len(codes)), values.slice(first, 4))

    key = pa.chunked_array([part(0, [1, 2, None, 0, 3]), part(0, []), part(1, [0, 3, 2, 1])])
    table = pa.table({"unused": range(9), "k": key, "v": range(1, 10)})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        for source in (table, table.to_reader()):
            result = session.sql("SELECT k, sum(v) AS n FROM t WHERE v > 1 GROUP BY k ORDER BY k NULLS LAST",
                                 tables={"t": source}).to_arrow()
            assert result["k"].type == kind
            assert result.to_pydict() == {"k": [a, b, None], "n": [17, 11, 16]}
    assert runtime.stats()["working_live_bytes"] == 0


def test_only_a_key_can_stay_encoded():
    values = pa.array(["ONE", "two", "ONE", None])
    codes = pa.array([0, 1, 2, 3, None], pa.int32())
    table = pa.table({"k": pa.DictionaryArray.from_arrays(codes, values), "other": pa.array(["x"] * 5).dictionary_encode()})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for query in (
            "SELECT k, other, count(k) AS n FROM t GROUP BY k, other HAVING count(k) > 0",
            "SELECT k, other, count(*) AS n FROM t WHERE lower(k) IN ('one', 'two') GROUP BY k, other",
            "SELECT k, other, count(*) AS n FROM t GROUP BY k, lower(k), other HAVING k IS NOT NULL",
        ):
            result = session.sql(query + " ORDER BY k", tables={"t": table.to_reader()}).to_arrow()
            assert result.to_pydict() == {"k": ["ONE", "two"], "other": ["x", "x"], "n": [2, 1]}


def test_filters_on_a_dictionary_key():
    entries = pa.array(["", "z", "", None, "a", "z"])
    codes = pa.array([0, 1, 2, 3, 4, 5, None, 5], pa.int32())
    table = pa.table({"k": pa.DictionaryArray.from_arrays(codes, entries), "v": range(len(codes))})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        for predicate, values in [
            ("k <> ''", [("a", 4), ("z", 13)]),
            ("'' = k", [("", 2)]),
            ("k = 'z'", [("z", 13)]),
            ("'z' <> k AND v > 1", [("", 2), ("a", 4)]),
            ("k IS NULL", [(None, 9)]),
        ]:
            query = f"SELECT k, sum(v) AS total FROM t WHERE {predicate} GROUP BY k ORDER BY k"
            out = session.sql(query, tables={"t": table.to_reader()}).to_arrow()
            assert out.to_pylist() == [{"k": k, "total": total} for k, total in values]


def test_invalid_entry_is_checked_even_when_the_rows_are_filtered():
    bad = pa.DictionaryArray.from_arrays(pa.array([0, 3], pa.int32()), pa.array(["a"]), safe=False)
    table = pa.table({"k": bad, "keep": [True, False]})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="dictionary index out of range"):
            session.sql("SELECT k, count(*) FROM t WHERE keep GROUP BY k", tables={"t": table.to_reader()}).collect()
    assert runtime.stats()["working_live_bytes"] == 0


def test_uint32_direct_indices_and_bounds():
    ok = pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], pa.uint32()), pa.array(["a", "b"]))
    bad = pa.DictionaryArray.from_arrays(pa.array([0, 2], pa.uint32()), pa.array(["a", "b"]), safe=False)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        out = session.sql("SELECT k, count(*) AS n FROM t GROUP BY k ORDER BY k",
                          tables={"t": pa.table({"k": ok}).to_reader()}).to_arrow()
        assert out.to_pydict() == {"k": ["a", "b"], "n": [2, 1]}
        with pytest.raises(ValueError, match="dictionary index out of range"):
            session.sql("SELECT k, count(*) FROM t GROUP BY k",
                        tables={"t": pa.table({"k": bad}).to_reader()}).collect()
    assert runtime.stats()["working_live_bytes"] == 0


def test_distinct_and_count_distinct_with_dictionary_key():
    values = pa.array(["x", "y", "x", None])
    codes = pa.array([0, 1, 2, 3, None, 0, 1], pa.int32())
    table = pa.table({"k": pa.DictionaryArray.from_arrays(codes, values), "v": [10, 20, 10, 30, 40, 11, 20]})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        distinct_k = session.sql("SELECT DISTINCT k FROM t WHERE k IS NOT NULL ORDER BY k",
                                 tables={"t": table.to_reader()}).to_arrow()
        assert distinct_k.to_pydict() == {"k": ["x", "y"]}
        count_distinct_k = session.sql("SELECT count(DISTINCT k) AS n FROM t",
                                       tables={"t": table.to_reader()}).to_arrow()
        assert count_distinct_k.to_pydict() == {"n": [2]}
        grouped = session.sql("SELECT k, count(DISTINCT v) AS dv, count(*) AS n FROM t GROUP BY k ORDER BY k NULLS LAST",
                              tables={"t": table.to_reader()}).to_arrow()
        assert grouped.to_pydict() == {"k": ["x", "y", None], "dv": [2, 1, 2], "n": [3, 2, 2]}
    assert runtime.stats()["working_live_bytes"] == 0


def test_distinct_values_beside_other_aggregates():
    keys = pa.DictionaryArray.from_arrays(pa.array([0, 1, 0, 1, None, 0], pa.int32()), pa.array(["p", "q"]))
    counted = pa.DictionaryArray.from_arrays(pa.array([0, 1, 2, 3, 0, None], pa.int32()), pa.array(["x", "y", "x", None]))
    table = pa.table({"k": keys, "d": counted, "v": [1, 2, 3, 4, 5, 6]})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        for query, rows in [
            ("SELECT count(DISTINCT d) AS a, sum(v) AS b FROM t", [{"a": 2, "b": 21}]),
            ("SELECT count(DISTINCT d) AS a, sum(v) AS b FROM t WHERE d <> 'y'", [{"a": 1, "b": 9}]),
            ("SELECT count(DISTINCT d) AS a, max(d) AS b FROM t", [{"a": 2, "b": "y"}]),
            ("SELECT count(DISTINCT d) AS a, count(DISTINCT k) AS b, count(d) AS c FROM t", [{"a": 2, "b": 2, "c": 4}]),
            ("SELECT k, count(DISTINCT d) AS a, sum(v) AS b FROM t GROUP BY k ORDER BY k NULLS LAST",
             [{"k": "p", "a": 1, "b": 10}, {"k": "q", "a": 1, "b": 6}, {"k": None, "a": 1, "b": 5}]),
        ]:
            assert session.sql(query, tables={"t": table.to_reader()}).to_arrow().to_pylist() == rows, query
    assert runtime.stats()["working_live_bytes"] == 0


def test_sliced_record_batch_and_empty_dictionary_strings():
    for index in (pa.int32(), pa.int16()):
        batch = pa.record_batch({
            "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0, 1, 0], index), pa.array(["", ""])),
            "v": pa.array([1, 2, 3, 4, 5]),
        }).slice(1, 3)
        reader = pa.RecordBatchReader.from_batches(batch.schema, [batch, batch])
        with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
            out = session.sql("SELECT k, sum(v) AS total FROM t GROUP BY k", tables={"t": reader}).to_arrow()
            assert out.to_pydict() == {"k": [""], "total": [18]}
        assert runtime.stats()["working_live_bytes"] == 0


def test_dictionary_nullability_matches_plain_import():
    # PyArrow dictionary value schemas remain nullable even when the outer field is non-nullable,
    # so both grouping and plain scans propagate nulls from either indices or dictionary values.
    schema = pa.schema([pa.field("k", pa.dictionary(pa.int32(), pa.string()), nullable=False)])
    null_index = pa.record_batch([pa.DictionaryArray.from_arrays(pa.array([0, None], pa.int32()), pa.array(["a"]))], schema=schema)
    null_entry = pa.record_batch([pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int32()), pa.array(["a", None]))], schema=schema)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for batch in (null_index, null_entry):
            grouped = session.sql(
                "SELECT k, count(*) AS n FROM t GROUP BY k ORDER BY k NULLS LAST",
                tables={"t": pa.RecordBatchReader.from_batches(schema, [batch])},
            ).to_arrow()
            assert grouped.to_pydict() == {"k": ["a", None], "n": [1, 1]}
    assert runtime.stats()["working_live_bytes"] == 0


def test_repeated_wide_string_avoids_offset_overflow():
    # Expanding 65,536 copies of a 32 KiB string into flat 32-bit offsets would overflow 2 GiB.
    wide = "x" * 32768
    codes = pa.array([0] * 65536, pa.int32())
    table = pa.table({"k": pa.DictionaryArray.from_arrays(codes, pa.array([wide]))})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        grouped = session.sql("SELECT k, count(*) AS n FROM t GROUP BY k", tables={"t": table.to_reader()}).to_arrow()
        assert grouped.to_pydict() == {"k": [wide], "n": [65536]}
        filtered = session.sql("SELECT count(DISTINCT k) AS n FROM t WHERE k <> ''",
                               tables={"t": table.to_reader()}).to_arrow()
        assert filtered.to_pydict() == {"n": [1]}
        beside_another = session.sql("SELECT count(DISTINCT k) AS d, count(*) AS n FROM t", tables={"t": table.to_reader()}).to_arrow()
        assert beside_another.to_pydict() == {"d": [1], "n": [65536]}
    assert runtime.stats()["working_live_bytes"] == 0
