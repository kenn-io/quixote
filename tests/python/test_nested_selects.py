"""Nested selects that use a computed column several times. Each level multiplies an expression that is inserted into the next."""
import functools
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

LEVELS = 60  # Walked as a tree, 2^60 and 3^60 nodes.
SUM = "k + k"
CASE = "CASE WHEN k > 5 THEN k - 3 ELSE k + 4 END"
# These operators can fail, but not with these operands.
CHECKED = "abs((k + k) % 1000) // 3 + CAST(k % 100 AS TINYINT) + k % nullif(k % 7, 0)"
# These give NaN or infinity where they have no result.
MATHS = "k + sign(sqrt(k) + ln(k) + log10(k) + log2(k) + exp(k) + power(k, 2))"


def after(step):
    """`k` after all levels, for k = 1, 2 and 3."""
    return [functools.reduce(lambda k, _: k if k is None else step(k), range(LEVELS), k) for k in (1, 2, 3)]


EXPECTED = {
    SUM: [2**60, 2 * 2**60, 3 * 2**60],
    CASE: after(lambda k: k - 3 if k > 5 else k + 4),
    CHECKED: after(lambda k: 2 * k % 1000 // 3 + k % 100 + k % (k % 7) if k % 7 else None),
    MATHS: [1 + LEVELS, 2 + LEVELS, 3 + LEVELS],
}


@pytest.fixture
def session():
    with qe.Runtime(cpu_threads=2, memory_limit="64 MiB") as runtime, qe.Session(runtime) as opened:
        yield opened


@pytest.fixture(params=["table", "parquet"] if os.environ.get("QUIXOTE_TEST_PARQUET") else ["table"])
def source(request, session, tmp_path):
    table = pa.table({"k": pa.array([1, 2, 3], pa.int64()), "x": pa.array([0, 1, 2], pa.int64())})
    if request.param == "table":
        session.register("t", table)
        return "t"
    pq.write_table(table, tmp_path / "t.parquet")
    return f"read_parquet('{(tmp_path / 't.parquet').as_posix()}')"


def ctes(select, source, levels=LEVELS):
    """`select` reads {}, and each level reads the one before."""
    names = [source, *(f"c{i}" for i in range(1, levels + 1))]
    return "WITH " + ", ".join(f"{name} AS ({select.format(before)})" for before, name in zip(names, names[1:])) + " "


@pytest.mark.parametrize("step", EXPECTED)
def test_many_levels_of_ctes(session, source, step):
    query = ctes(f"SELECT {step} AS k FROM {{}}", source) + f"SELECT k FROM c{LEVELS}"
    assert session.sql(query).to_arrow().to_pydict() == {"k": EXPECTED[step]}


@pytest.mark.parametrize("step", EXPECTED)
def test_many_levels_of_subqueries(session, source, step):
    query = f"SELECT {step} AS k FROM (" * LEVELS + f"SELECT k FROM {source}" + ") t" * LEVELS
    assert session.sql(query).to_arrow().to_pydict() == {"k": EXPECTED[step]}


@pytest.mark.parametrize("level", [
    "SELECT a.k + a.k AS k, a.x FROM ({}) AS a JOIN {} AS b ON b.x = a.x",
    "SELECT a.k + a.k AS k, a.x FROM ({}) AS a UNION ALL SELECT k, x FROM {} WHERE x > 5",
], ids=["joins", "unions"])
def test_many_levels_with_a_step_between(session, source, level):
    # A sum that can overflow is computed above a join, and a condition on it below a UNION ALL.
    query = f"SELECT k, x FROM {source}"
    for _ in range(40):
        query = level.format(query, source)
    rows = session.sql(f"SELECT k FROM ({query}) AS q WHERE k > 0 AND x < 3 ORDER BY x").to_arrow()
    assert rows.to_pydict() == {"k": [2**40, 2 * 2**40, 3 * 2**40]}


def test_a_cast_of_a_struct_below_many_levels(session, source):
    # The cast can fail, so it stays an expression, but what it reads gets a stage of its own. The
    # copy that reads the stage has to convert the fields as before.
    cast = f"""SELECT CAST(p AS STRUCT(b STRUCT(c VARCHAR), a SMALLINT)) AS s
               FROM (SELECT struct_pack(a := x % 100 + 2, b := struct_pack(c := (x + 1) % 2)) AS p FROM {source}) AS packed"""
    query = ctes("SELECT CASE WHEN s.a > 2 THEN s ELSE s END AS s FROM {}", f"({cast}) AS q", 7) + "SELECT s, s.b.c AS c FROM c7"
    assert session.sql(query).to_arrow().to_pylist() == [
        {"s": {"b": {"c": "1"}, "a": 2}, "c": "1"},
        {"s": {"b": {"c": "0"}, "a": 3}, "c": "0"},
        {"s": {"b": {"c": "1"}, "a": 4}, "c": "1"},
    ]


def test_a_cast_of_a_struct_from_the_second_column(session, source):
    # A scan of a file returns this column as its first, so the expressions are copied with new numbers.
    query = f"SELECT CAST(p AS STRUCT(b INTEGER, a VARCHAR)) AS s FROM (SELECT struct_pack(a := x, b := x + 7) AS p FROM {source}) AS q"
    assert session.sql(query).to_arrow().to_pylist() == [{"s": {"b": x + 7, "a": str(x)}} for x in range(3)]


def test_many_selects_in_a_loop(session, source):
    k = qe.col("k")
    double = branch = session.sql(f"SELECT k FROM {source}")
    for _ in range(LEVELS):
        double = double.select((k + k).alias("k"))
        branch = branch.select(qe.if_else(k > 5, k - 3, k + 4).alias("k"))
    assert double.to_arrow().to_pydict() == {"k": EXPECTED[SUM]}
    assert branch.to_arrow().to_pydict() == {"k": EXPECTED[CASE]}


@pytest.mark.parametrize("last, expected", {
    "SELECT sum(k) AS a, max(k + k) AS b FROM c12": [{"a": 6 * 2**12, "b": 6 * 2**12}],
    "SELECT k % 5 AS a, count(*) AS b FROM c12 GROUP BY k % 5 ORDER BY a": [{"a": 1, "b": 1}, {"a": 2, "b": 1}, {"a": 3, "b": 1}],
    "SELECT k AS a, row_number() OVER (ORDER BY k DESC) AS b FROM c12 WHERE k > 5000 ORDER BY a": [{"a": 8192, "b": 2}, {"a": 12288, "b": 1}],
    "SELECT a.k AS a, b.x AS b FROM c12 a JOIN c12 b ON a.k = b.k + b.k": [{"a": 8192, "b": 0}],
}.items())
def test_the_column_is_used_by_other_operators(session, source, last, expected):
    # 2^12 nodes are enough to give the column a stage of its own.
    query = session.sql(ctes("SELECT k + k AS k, x FROM {}", source, 12) + last)
    assert query.to_arrow().to_pylist() == expected


@pytest.mark.parametrize("last, expected", {
    "SELECT CASE WHEN x <> 0 THEN r ELSE -1 END AS r FROM c12": [-1, 0, 0],
    "SELECT r FROM c12 WHERE x > 0": [0, 0],
    "SELECT k AS r FROM c12": [2**12, 2 * 2**12, 3 * 2**12],
}.items())
def test_a_stage_computes_nothing_that_can_fail(session, source, last, expected):
    # `10 % x` fails in the first row. The stages that `k` needs must not compute it there.
    start = f"(SELECT k, x, 10 % x AS r FROM {source})"
    query = session.sql(ctes("SELECT k + k AS k, x, r FROM {}", start, 12) + last)
    assert query.explain().count("select [") > 1
    assert query.to_arrow().to_pydict() == {"r": expected}


def test_the_error_is_the_same_as_without_a_stage(session, source):
    start = f"(SELECT k, x, 10 % x AS r FROM {source})"
    query = session.sql(ctes("SELECT k + k AS k, x, r FROM {}", start, 12) + "SELECT k, r FROM c12")
    with pytest.raises(ValueError, match="division by zero"):
        query.collect()


@pytest.mark.parametrize("step", ["(k + k) % (x + 1)", "CAST(k AS DECIMAL(38, 0)) + CAST(k AS DECIMAL(38, 0))",
                                  "CASE WHEN x > 0 THEN 10 % x + k ELSE k END", "abs(k) + k"])
def test_a_column_that_can_fail_is_refused_before_it_never_ends(session, source, step):
    query = ctes(f"SELECT {step} AS k, x FROM {{}}", source) + f"SELECT k FROM c{LEVELS}"
    with pytest.raises(qe.ResourceLimitError, match="repeat a computed column too often"):
        session.sql(query).collect()


def test_a_record_of_its_own_fields_is_refused_as_well(session):
    value = session.from_arrow(pa.table({"v": [{"a": 1}]}))
    with pytest.raises(qe.ResourceLimitError, match="repeat a computed column too often"):
        for _ in range(LEVELS):
            value = value.select(qe.struct_(a=qe.col("v").struct_field("a"), b=qe.col("v").struct_field("a")).alias("v"))


def test_a_few_levels_stay_one_select(session, source):
    query = session.sql(ctes("SELECT k + k AS k FROM {}", source, 5) + "SELECT k FROM c5")
    assert query.explain().count("select [") == 1
    assert query.to_arrow().to_pydict() == {"k": [32, 64, 96]}
