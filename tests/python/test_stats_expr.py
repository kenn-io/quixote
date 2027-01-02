"""The methods of expressions for spreads and any_value. Their values are in tests/native/aggregate_blocks_test.cc."""
import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        yield session


def test_spreads(session):
    x = qe.col("v")
    values = [value.alias(f"x{i}") for i, value in enumerate((x.var_pop(), x.var_samp(), x.variance(), x.stddev_pop(), x.stddev_samp(), x.stddev()))]
    query = session.from_arrow(pa.table({"k": [0] * 8 + [1], "v": [2, 4, 4, 4, 5, 5, 7, 9, 1]}))
    whole = pa.table(query.filter(qe.col("k") == 0).select(*values).collect())
    assert [column[0].as_py() for column in whole.columns] == pytest.approx([4, 32 / 7, 32 / 7, 2, (32 / 7) ** 0.5, (32 / 7) ** 0.5])
    assert {(field.type, field.nullable) for field in whole.schema} == {(pa.float64(), True)}
    # One value has no spread, and a sample of one has none that is known.
    grouped = pa.table(query.group_by("k").agg(*values).sort("k").collect())
    assert list(grouped.to_pylist()[1].values()) == [1, 0, None, None, 0, None, None]


def test_grouped_any_value_is_nullable_only_when_its_input_is(session):
    schema = pa.schema([pa.field("k", pa.int64(), nullable=False), pa.field("text", pa.string(), nullable=False),
                        pa.field("n", pa.int64(), nullable=False), pa.field("maybe", pa.string()),
                        pa.field("pair", pa.struct([("a", pa.int64())]), nullable=False)])
    data = pa.table({"k": [1, 1, 2], "text": ["a", "a", "b"], "n": [7, 7, 8], "maybe": [None, None, "c"],
                     "pair": [{"a": 1}, {"a": 1}, {"a": 2}]}, schema=schema)
    picks = [qe.col(name).any_value().alias(name) for name in ("text", "n", "maybe", "pair")]
    grouped = pa.table(session.from_arrow(data).group_by("k").agg(*picks).collect()).sort_by("k")
    assert {f.name: f.nullable for f in grouped.schema} == {
        "k": False, "text": False, "n": False, "maybe": True, "pair": False}
    assert grouped.to_pydict() == {"k": [1, 2], "text": ["a", "b"], "n": [7, 8], "maybe": [None, "c"],
                                   "pair": [{"a": 1}, {"a": 2}]}
    # A value computed from the pick sees the same nullability.
    shown = pa.table(session.from_arrow(data).group_by("k").agg(*picks).select(
        qe.col("text").concat(qe.col("text")).alias("twice")).collect())
    assert not shown.schema.field("twice").nullable and sorted(shown["twice"].to_pylist()) == ["aa", "bb"]
    # Without a group there is one row even for no input, so the pick can be null.
    alone = pa.table(session.from_arrow(data.slice(0, 0)).select(qe.col("text").any_value().alias("text")).collect())
    assert alone.schema.field("text").nullable and alone.to_pydict() == {"text": [None]}
