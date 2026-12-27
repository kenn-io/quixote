"""Inspect native schemas and immutable results through the public API."""
import gc
import json
import os
import subprocess
import sys
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("precision,scale", [(True, 0), (False, 0), (2, True), (2, False)])
def test_decimal_type_parameters_reject_booleans(precision, scale):
    with pytest.raises(TypeError):
        qe.Type.decimal128(precision, scale)


@pytest.mark.parametrize("precision,scale", [(1 << 32, 0), (9, 1 << 32), (-(1 << 32), 0)])
def test_decimal_type_parameters_reject_out_of_range_integers(precision, scale):
    with pytest.raises(OverflowError):
        qe.Type.decimal128(precision, scale)


def test_bound_schema_preserves_types_and_binary_metadata():
    schema = pa.schema([
        pa.field("x", pa.int64(), metadata={b"unit": b"a\x00\xff"}),
        pa.field("flag", pa.bool_(), nullable=False),
        pa.field("day", pa.date32()),
        pa.field("amount", pa.decimal128(9, 2)),
    ], metadata=[(b"source", b"\xff\x00"), (b"source", b"second")])
    batch = pa.record_batch([
        pa.array([1, None], pa.int64()), pa.array([True, False]),
        pa.array([0, None], pa.date32()),
        pa.array([Decimal("1.23"), None], pa.decimal128(9, 2)),
    ], schema=schema)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch)
        description = query.schema
        assert isinstance(description, qe.Schema)
        assert isinstance(description.fields, tuple)
        assert [field.name for field in description.fields] == ["x", "flag", "day", "amount"]
        assert [field.nullable for field in description.fields] == [True, False, True, True]
        assert [field.type.id for field in description.fields] == [
            qe.TypeId.INT64, qe.TypeId.BOOLEAN, qe.TypeId.DATE32, qe.TypeId.DECIMAL128]
        assert description.fields[3].type.precision == 9
        assert description.fields[3].type.scale == 2
        assert description.fields[0].metadata == ((b"unit", b"a\x00\xff"),)
        assert description.metadata == ((b"source", b"\xff\x00"), (b"source", b"second"))
        projected = query.select(qe.col("x").alias("renamed"), (qe.col("x") + 1).alias("computed"))
        assert projected.schema.fields[0].metadata == ((b"unit", b"a\x00\xff"),)
        assert projected.schema.fields[1].metadata == ()
        assert projected.schema.metadata == description.metadata
        reduced = query.select(qe.col("amount").sum().alias("total"), qe.count_rows().alias("rows"))
        assert repr(reduced.schema.fields[0].type) == "decimal128(38, 2)"
        assert reduced.schema.fields[1].type == qe.Type.int64
        assert not reduced.schema.fields[1].nullable


def test_schema_inspection_does_not_pull_or_consume_stream():
    pulls = []
    schema = pa.schema([("x", pa.int64())])

    def batches():
        pulls.append("pull")
        yield pa.record_batch({"x": [1, None, 3]})

    reader = pa.RecordBatchReader.from_batches(schema, batches())
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(reader).select((qe.col("x") + 1).alias("value"))
        assert query.schema.fields[0].name == "value"
        assert query.schema == query.schema
        assert pulls == []
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert pa.table(query.collect()).to_pydict() == {"value": [2, None, 4]}
        assert pulls == ["pull"]


def test_schema_snapshots_are_immutable_and_do_not_retain_output():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [1, None, 3]})).select(
            (qe.col("x") + 1).alias("value"))
        result = query.collect()
        batch = next(result.iter_batches())
        cursor = query.stream()
        snapshots = [query.schema, result.schema, batch.schema, cursor.schema]
        cursor.close()
        assert all(schema == snapshots[0] for schema in snapshots)
        field = snapshots[0].fields[0]
        with pytest.raises(AttributeError):
            field.name = "changed"
        with pytest.raises(AttributeError):
            field.type = qe.Type.boolean
        with pytest.raises(AttributeError):
            snapshots[0].fields = ()
        assert runtime.stats()["held_bytes"] > 0
        del result, batch, query, cursor
        gc.collect()
        assert runtime.stats()["held_bytes"] == 0
    assert field.name == "value" and repr(field.type) == "int64"
    assert snapshots[0].fields[0].name == "value"


def test_result_iterators_are_independent_and_outlive_runtime():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [1, None, 3]})).select(
            (qe.col("x") + 1).alias("value"))
        result = query.collect()
        left, right = result.iter_batches(), result.iter_batches()
        first = next(left)
        del result, query
        gc.collect()
    remaining = list(left)
    whole = list(right)
    assert pa.Table.from_batches([pa.record_batch(batch) for batch in [first, *remaining]]).to_pydict() == {
        "value": [2, None, 4]}
    assert pa.Table.from_batches([pa.record_batch(batch) for batch in whole]).to_pydict() == {
        "value": [2, None, 4]}


def test_empty_result_keeps_schema_and_repeatable_exports():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [1, 2]})).filter(qe.col("x") < 0)
        result = query.collect()
        assert result.schema == query.schema
        assert sum(batch.num_rows for batch in result.iter_batches()) == 0
        assert sum(batch.num_rows for batch in result.iter_batches()) == 0
        assert pa.table(result).to_pydict() == {"x": []}


def test_dtype_values_have_clean_process_teardown(tmp_path):
    program = '''
import quixote as qe
for expected, name in [(qe.TypeId.INT64, "int64"), (qe.TypeId.BOOLEAN, "boolean"),
                       (qe.TypeId.DATE32, "date32")]:
    assert getattr(qe.Type, name).id == expected
assert qe.Type.decimal128(9, 2) == qe.Type.decimal128(9, 2)
'''
    command = ["uv", "run", "--no-project", "--python", sys.executable,
               "python", "-I", "-c", program]
    # Signed uv drops inherited DYLD settings before starting the child on macOS.
    loader = {key: value for key, value in os.environ.items() if key.startswith("DYLD_")}
    if loader:
        env_file = tmp_path / "child.env"
        env_file.write_text("".join(f"{key}={json.dumps(value)}\n" for key, value in loader.items()))
        command[2:2] = ["--env-file", str(env_file)]
    child = subprocess.run(command, capture_output=True, text=True, timeout=15)
    assert child.returncode == 0, child.stdout + child.stderr
    assert child.stderr == ""


def test_equal_descriptors_do_not_use_identity_hashing():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [1]}))
        left, right = query.schema, query.schema
        for first, second in [(left, right), (left.fields[0], right.fields[0]),
                              (left.fields[0].type, right.fields[0].type)]:
            assert first == second
            with pytest.raises(TypeError):
                hash(first)


def test_select_column_names_and_expressions():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [1, None, 3], "y": [10, 20, 30]}))
        projected = query.select("y", (qe.col("x") + 1).alias("next"))
        assert [field.name for field in projected.schema.fields] == ["y", "next"]
        assert pa.table(projected.collect()).to_pydict() == {"y": [10, 20, 30], "next": [2, None, 4]}
        with pytest.raises(ValueError):
            query.select("missing")
