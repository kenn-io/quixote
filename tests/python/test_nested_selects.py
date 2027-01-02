"""Nested selects that use a computed column several times. Each level multiplies an expression that is inserted into the next. The answers of SQL are in
tests/sql_templates/repeated_parts.py."""
import pyarrow as pa
import pytest
import quixote as qe

LEVELS = 60  # Walked as a tree, 2^60 and 3^60 nodes.


@pytest.fixture
def session():
    with qe.Runtime(cpu_threads=2, memory_limit="64 MiB") as runtime, qe.Session(runtime) as opened:
        opened.register("t", pa.table({"k": [1, 2, 3], "x": [0, 1, 2]}))
        yield opened


def test_many_selects_in_a_loop(session):
    k = qe.col("k")
    double = branch = session.sql("SELECT k FROM t")
    expected = [1, 2, 3]
    for _ in range(LEVELS):
        double = double.select((k + k).alias("k"))
        branch = branch.select(qe.if_else(k > 5, k - 3, k + 4).alias("k"))
        expected = [n - 3 if n > 5 else n + 4 for n in expected]
    assert double.to_arrow().to_pydict() == {"k": [2**60, 2 * 2**60, 3 * 2**60]}
    assert branch.to_arrow().to_pydict() == {"k": expected}


def test_a_record_of_its_own_fields_is_refused_as_well(session):
    value = session.from_arrow(pa.table({"v": [{"a": 1}]}))
    with pytest.raises(qe.ResourceLimitError, match="repeat a computed column too often"):
        for _ in range(LEVELS):
            value = value.select(qe.struct_(a=qe.col("v").struct_field("a"), b=qe.col("v").struct_field("a")).alias("v"))


def test_an_expression_that_doubles_itself_is_refused_before_it_is_planned(session):
    """The same loop without a select for each step. Planned, each of these would take years."""
    k = total = qe.col("k")
    for _ in range(LEVELS):
        total = total + total
    table = session.sql("SELECT * FROM t")
    for query in (lambda: table.select(total.alias("total")), lambda: table.filter(total < 5), lambda: table.with_columns(total=total),
                  lambda: table.group_by("x").agg(total.sum().alias("total")),
                  lambda: table.join(table, on="k", filter=total < qe.col("x")),
                  lambda: table.window(total.sum().alias("total"), order_by="k")):
        with pytest.raises(qe.ResourceLimitError, match="Compute the inner part as a column in a select of its own"):
            query()
    assert table.select((k + k).alias("k")).select(((k + k) + (k + k)).alias("k")).to_arrow().to_pydict() == {"k": [8, 16, 24]}


def test_only_many_levels_give_the_column_a_stage_of_its_own(session):
    def selects(levels):
        query = "SELECT k + k AS k, r FROM (" * levels + "SELECT k, 10 % x AS r FROM t" + ") q" * levels
        return session.sql(f"SELECT CASE WHEN k > 0 THEN r END AS r FROM ({query}) q").explain().count("select [")

    assert selects(5) == 1 < selects(12)
