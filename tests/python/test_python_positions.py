"""Positions in lists and texts count as those of Python do."""
import itertools

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as opened:
        yield opened


def test_parts_of_lists_and_texts_are_those_of_python(session):
    text = "añ日🎉"
    ends = [None, *range(-6, 7)]
    parts = list(itertools.product(ends, ends))
    values, words = qe.col("l"), qe.col("s")
    rows = session.from_arrow(pa.table({"l": [list(range(n)) for n in range(5)], "s": [text[:n] for n in range(5)]}))
    got = pa.table(rows.select(*(e[a:b].alias(f"{kind}{i}") for i, (a, b) in enumerate(parts) for kind, e in (("l", values), ("s", words)))).collect())
    for i, (a, b) in enumerate(parts):
        assert got[f"l{i}"].to_pylist() == [list(range(n))[a:b] for n in range(5)], (a, b)
        assert got[f"s{i}"].to_pylist() == [text[:n][a:b] for n in range(5)], (a, b)
    elements = pa.table(rows.select(*(values[i].alias(str(i)) for i in range(-5, 5))).collect())
    for i in range(-5, 5):
        assert elements[str(i)].to_pylist() == [list(range(n))[i] if -n <= i < n else None for n in range(5)]


def test_computed_ends(session):
    rows = session.from_arrow(pa.table({"l": [[1, 2, 3], [4, 5], None], "i": [1, None, 0]}))
    got = pa.table(rows.select(qe.col("l")[qe.col("i"):].alias("a"), qe.col("l")[:qe.col("i") + 1].alias("b")).collect())
    assert got.to_pydict() == {"a": [[2, 3], None, None], "b": [[1, 2], None, None]}


def test_an_expression_is_no_sequence():
    values = qe.col("l")
    with pytest.raises(ValueError, match="step"):
        values[::2]
    for at in ("name", 1.0, True, qe.col("i"), None):
        with pytest.raises(TypeError, match=r"e\[0\].*struct_field\(\).*map_get\(\)"):
            values[at]
    with pytest.raises(TypeError, match="a position must be an integer or an expression"):
        values["a":]
    with pytest.raises(OverflowError):
        values[2**70]
    with pytest.raises(TypeError):
        iter(values)
    with pytest.raises(TypeError):
        1 in values


def test_a_text_has_no_elements(session):
    rows = session.from_arrow(pa.table({"s": ["abc"]}))
    with pytest.raises(TypeError, match=r"name\[0:1\]"):
        rows.select(qe.col("s")[0])


def test_the_old_methods_say_what_to_write():
    values = qe.col("l")
    with pytest.raises(AttributeError, match=r"Write e\[1:3\] for e\.slice\(2, 3\), and e\[1:-1\] for e\.slice\(2, -2\)"):
        values.slice(2, 3)
    with pytest.raises(AttributeError, match=r"Write e\[0\] for e\.list_element\(0\)"):
        values.list_element(0)
    with pytest.raises(AttributeError, match="no attribute 'nothing'$"):
        values.nothing
    assert not hasattr(values, "slice") and hasattr(values, "substr")
