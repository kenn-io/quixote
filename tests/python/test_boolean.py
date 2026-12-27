"""Three-valued expressions and checked failures through the public query API."""
from decimal import Decimal
import os

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("contexts", [1, 4])
def test_boolean_truth_tables_slices_streaming_filter_and_grouping(contexts):
    repeats = 14565
    left = [False, False, False, True, True, True, None, None, None]
    right = [False, True, None, False, True, None, False, True, None]
    batch = pa.record_batch({"a": pa.array(left * repeats), "b": pa.array(right * repeats),
                             "id": range(9 * repeats)}).slice(3)
    a, b = qe.col("a"), qe.col("b")
    with make_runtime(cpu_threads=4, memory_limit="128 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="64 MiB"
    ) as session:
        query = session.from_arrow(batch)
        projected = query.select((a & b).alias("and"), (a | b).alias("or"), (~a).alias("not"),
            a.is_null().alias("null"), b.is_not_null().alias("present"),
            (False & a).alias("false"), (True | a).alias("true"))
        assert [field.nullable for field in projected.schema.fields] == [
            True, True, True, False, False, True, True]
        expected = {
            "and": ([False, False, False, False, True, None, False, None, None] * repeats)[3:],
            "or": ([False, True, None, True, True, True, None, True, None] * repeats)[3:],
            "not": ([True, True, True, False, False, False, None, None, None] * repeats)[3:],
            "null": ([False] * 6 + [True] * 3) * repeats,
            "present": ([True, True, False] * 3 * repeats)[3:],
            "false": [False] * batch.num_rows,
            "true": [True] * batch.num_rows,
        }
        expected["null"] = expected["null"][3:]
        assert pa.table(projected.collect(max_contexts=contexts)).to_pydict() == expected
        with projected.stream(max_contexts=contexts) as stream:
            retained = list(stream)
        assert pa.Table.from_batches([pa.record_batch(b) for b in retained]).to_pydict() == expected
        selected = query.filter((a | b) & ~a).select("id").collect(max_contexts=contexts)
        assert pa.table(selected).column(0).to_pylist() == [9 * i + 1 for i in range(1, repeats)]
        counts = query.select((a & b).count().alias("known"), a.is_null().count().alias("rows")).collect(
            max_contexts=contexts)
        assert pa.table(counts).to_pydict() == {"known": [6 * repeats - 3], "rows": [batch.num_rows]}
        groups = query.group_by((a & b).alias("key")).agg(qe.count_rows().alias("rows")).collect(
            max_contexts=contexts)
        assert {r["key"]: r["rows"] for r in pa.table(groups).to_pylist()} == {
            False: 5 * repeats - 3, True: repeats, None: 3 * repeats}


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


def test_checked_failures_cross_boolean_nodes_without_payload_dependent_nulls():
    maximum = Decimal("99999999999999999999999999999999999999")
    overflow = qe.lit(maximum) + Decimal("1")
    comparison = overflow > Decimal("0")
    null = qe.col("b")
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"b": pa.array([None, None], pa.bool_()),
            "d": pa.array([None, None], pa.decimal128(38, 0)), "id": [0, 1]}))
        for expression in [True & comparison, False | comparison, comparison & null,
                           comparison | null, ~(comparison & null), (comparison | null).is_null(),
                           overflow.is_not_null()]:
            with pytest.raises(ValueError, match="overflow"):
                query.select(expression).collect()
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
        # The other side decides alone.
        decided = query.select((False & comparison).alias("both"), (comparison | True).alias("one")).collect()
        assert pa.table(decided).to_pydict() == {"both": [False, False], "one": [True, True]}
        # An independent null operand of a strict comparison masks the failed
        # branch; null tests over strict-null arithmetic still return known values.
        result = query.select(((comparison & null) == null).alias("masked"),
            ((comparison | null) != null).alias("also_masked"),
            (overflow + qe.col("d")).is_null().alias("null"),
            (qe.col("d") - overflow).is_not_null().alias("present")).collect()
        assert pa.table(result).to_pydict() == {
            "masked": [None, None], "also_masked": [None, None],
            "null": [True, True], "present": [False, False]}
        assert pa.table(query.filter(qe.col("id") < 0).select(comparison | null).collect()).num_rows == 0


def test_boolean_errors_filtered_rows_and_stale_scratch():
    maximum = Decimal("99999999999999999999999999999999999999")
    batch = pa.record_batch({"id": [0, 1, 2],
        "d": pa.array([maximum, Decimal("1"), None], pa.decimal128(38, 0)),
        "b": pa.array([None, True, False], pa.bool_())})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch)
        computed = ((qe.col("d") + Decimal("1")) > Decimal("0")) | qe.col("b")
        with pytest.raises(ValueError, match="overflow"):
            query.select(computed).collect()
        result = query.filter(qe.col("id") != 0).select(computed.alias("value"),
            (qe.col("d") + Decimal("1")).is_null().alias("null"),
            (qe.col("b") & False).alias("known")).collect()
        assert pa.table(result).to_pydict() == {
            "value": [True, None], "null": [False, True], "known": [False, False]}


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


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_boolean_predicates_on_parquet(tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "boolean.parquet"
    pq.write_table(pa.table({"x": [-1, 1, None], "y": [None, -1, 1],
        "d": pa.array([Decimal("1.00"), None, Decimal("3.00")], pa.decimal128(9, 2))}),
        path, compression="zstd")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        result = session.scan_parquet(path).filter(
            ((qe.col("x") > 0) | (qe.col("y") > 0)) & qe.col("d").is_not_null()).select(
                (~(qe.col("x") > 0)).alias("flag"), qe.col("d").is_null().alias("null")).collect()
    assert pa.table(result).to_pydict() == {"flag": [None], "null": [False]}


def _kleene_or(a, b):
    return True if a is True or b is True else None if a is None or b is None else False


def _kleene_and(a, b):
    return False if a is False or b is False else None if a is None or b is None else True


def _compare(op, a, b):
    return None if a is None or b is None else op(a, b)


@pytest.mark.parametrize("contexts", [1, 4])
def test_filter_by_disjunction_keeps_exactly_the_true_rows(contexts):
    # A filter decides OR and AND over plain comparisons arm by arm: the right
    # arm only sees rows the left arm left undecided. The rows kept must be
    # those a row-by-row evaluation finds true, with NULL arms, nested arms,
    # every comparable type, and both as the first filter and after another.
    import datetime as dt
    import operator as op
    import random

    rng = random.Random(7)
    n = 40_000
    maybe = lambda value: None if rng.random() < 0.1 else value
    start = dt.date(1995, 1, 1)
    data = {
        "k": list(range(n)),
        "i": [maybe(rng.randrange(50)) for _ in range(n)],
        "j": [rng.randrange(50) for _ in range(n)],
        "small": [rng.randrange(100) for _ in range(n)],
        "d": [maybe(Decimal(rng.randrange(5000)) / 100) for _ in range(n)],
        "w": [maybe(Decimal(rng.randrange(-50, 50)) * Decimal(10) ** 25) for _ in range(n)],
        "day": [maybe(start + dt.timedelta(days=rng.randrange(400))) for _ in range(n)],
        "s": [maybe(rng.choice(["a", "b", "c", "dd"])) for _ in range(n)],
        "b": [maybe(rng.random() < 0.3) for _ in range(n)],
    }
    table = pa.table({
        "k": pa.array(data["k"], pa.int64()), "i": pa.array(data["i"], pa.int64()),
        "j": pa.array(data["j"], pa.int64()), "small": pa.array(data["small"], pa.int32()),
        "d": pa.array(data["d"], pa.decimal128(15, 2)), "w": pa.array(data["w"], pa.decimal128(38, 0)),
        "day": pa.array(data["day"], pa.date32()), "s": pa.array(data["s"], pa.string()),
        "b": pa.array(data["b"], pa.bool_()),
    })
    table = pa.Table.from_batches(table.to_batches(max_chunksize=4096))
    c = qe.col
    big = Decimal(10) ** 26
    cutoff = start + dt.timedelta(days=200)
    cases = {
        "two comparisons": ((c("i") <= 11) | (c("i") >= 40),
                            lambda r: _kleene_or(_compare(op.le, r["i"], 11), _compare(op.ge, r["i"], 40))),
        "three ranges": (((c("d") >= Decimal("1")) & (c("d") <= Decimal("11")))
                         | ((c("d") >= Decimal("10")) & (c("d") <= Decimal("20")))
                         | ((c("d") >= Decimal("20")) & (c("d") <= Decimal("30"))),
                         lambda r: None if r["d"] is None else 1 <= r["d"] <= 30),
        "nested": (((c("i") < 10) | (c("small") > 90)) & ((c("day") < cutoff) | (c("s") == "b")),
                   lambda r: _kleene_and(
                       _kleene_or(_compare(op.lt, r["i"], 10), r["small"] > 90),
                       _kleene_or(_compare(op.lt, r["day"], cutoff), _compare(op.eq, r["s"], "b")))),
        "null arms": ((c("i") == 5) | (c("d") > Decimal("25")) | (c("s") != "a"),
                      lambda r: _kleene_or(_kleene_or(_compare(op.eq, r["i"], 5), _compare(op.gt, r["d"], 25)),
                                           _compare(op.ne, r["s"], "a"))),
        "wide decimal": ((c("w") < -big) | (c("w") > big),
                         lambda r: _kleene_or(_compare(op.lt, r["w"], -big), _compare(op.gt, r["w"], big))),
        "two columns": ((c("i") < c("j")) | (c("i") == c("j")),
                        lambda r: _compare(op.le, r["i"], r["j"])),
        "boolean column": (c("b") | (c("i") < 3),
                           lambda r: _kleene_or(r["b"], _compare(op.lt, r["i"], 3))),
        "arithmetic arm": (((c("i") + 1) > 45) | (c("j") < 5),
                           lambda r: _kleene_or(_compare(op.gt, None if r["i"] is None else r["i"] + 1, 45), r["j"] < 5)),
        "membership arm": (c("s").is_in(["a", "dd"]) | (c("i") > 45),
                           lambda r: _kleene_or(None if r["s"] is None else r["s"] in ("a", "dd"),
                                                _compare(op.gt, r["i"], 45))),
    }
    rows_of = [{name: data[name][i] for name in data} for i in range(n)]
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        for name, (predicate, truth) in cases.items():
            kept = [r["k"] for r in rows_of if truth(r) is True]
            assert kept and len(kept) < n, name
            query = session.from_arrow(table)
            result = pa.table(query.filter(predicate).select("k").collect(max_contexts=contexts))
            assert sorted(result["k"].to_pylist()) == kept, name
            later = [k for k in kept if k % 3 != 0]
            narrowed = session.from_arrow(table).filter((c("k") % 3) != 0).filter(predicate).select("k")
            result = pa.table(narrowed.collect(max_contexts=contexts))
            assert sorted(result["k"].to_pylist()) == later, name
