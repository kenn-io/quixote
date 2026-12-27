"""Which expressions can be null, and which operands AND, OR and NOT take. Their values are in tests/native/condition_blocks_test.cc."""
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


def test_null_predicates_on_all_types_and_computed_nullable_values():
    batch = pa.record_batch({"x": pa.array([1, None, 3], pa.int64()),
        "day": pa.array([None, 0, 1], pa.date32()), "b": [False, None, True],
        "d": pa.array([Decimal("1.23"), None, Decimal("0.00")], pa.decimal128(9, 2))})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch)
        result = query.select(qe.col("x").is_null().alias("x"),
            qe.col("day").is_not_null().alias("day"), qe.col("b").is_null().alias("b"),
            (qe.col("d") - Decimal("0.23")).is_null().alias("d"),
            ((qe.col("b") | True).is_null()).alias("known")).collect()
        assert pa.table(result).to_pydict() == {
            "x": [False, True, False], "day": [False, True, True],
            "b": [False, True, False], "d": [False, True, False], "known": [False] * 3}
        assert all(not f.nullable for f in result.schema.fields)


def test_boolean_binding_and_empty_input():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": pa.array([], pa.int64()),
                                                   "b": pa.array([], pa.bool_())}))
        for expression in [qe.col("x") & True, qe.col("b") | 1, ~qe.col("x")]:
            with pytest.raises(TypeError):
                query.select(expression)
        with pytest.raises(TypeError, match="truth value"):
            bool(qe.col("b") & True)
        output = query.select((~qe.col("b")).alias("not"), qe.col("x").is_null().alias("null"),
                              (qe.col("b") | True).alias("or")).collect()
        assert pa.table(output).to_pydict() == {"not": [], "null": [], "or": []}
