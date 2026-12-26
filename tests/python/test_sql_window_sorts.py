"""How many sorts window functions of one statement need, with results compared against DuckDB 2.0.1."""
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = pa.table({
    "id": list(range(12)),
    "p": ["a", "a", "b", "a", None, "b", "c", "a", "b", None, "a", "b"],
    "v": pa.array([5, 3, None, 3, 8, 1, 7, None, 2, 2, 9, 1], pa.int64()),
    "d": [0.5, 0.25, 0.75, 1.25, 1.5, 2.5, 3.5, 4.25, 0.5, 5.0, 0.125, 1.0],
})
W = "PARTITION BY p ORDER BY v, id"


@pytest.mark.parametrize("columns, sorts", [
    # The same partitions and order, with any frames and however they are written.
    (f"sum(v) OVER ({W}) AS a, rank() OVER ({W}) AS b, lag(v) OVER ({W}) AS c", 1),
    (f"sum(v) OVER ({W}) AS a, max(v) OVER ({W} ROWS 1 PRECEDING) AS b, count(*) OVER ({W} ROWS 1 PRECEDING) AS c, "
     f"first_value(id) OVER ({W} GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS d", 1),
    ("sum(v) OVER (PARTITION BY t.p ORDER BY V, id) AS a, rank() OVER w AS b", 1),
    ("sum(v) OVER (PARTITION BY id % 3 ORDER BY abs(v), id) AS a, count(v) OVER (PARTITION BY id % 3 ORDER BY abs(v), id) AS b", 1),
    # Another order, direction, place of the nulls or partition.
    (f"sum(v) OVER ({W}) AS a, sum(v) OVER (PARTITION BY p ORDER BY v DESC, id) AS b", 2),
    (f"sum(v) OVER ({W}) AS a, sum(v) OVER (PARTITION BY p ORDER BY v NULLS FIRST, id) AS b", 2),
    (f"sum(v) OVER ({W}) AS a, sum(v) OVER (ORDER BY v, id) AS b", 2),
    # Exact totals of a partition do not depend on its order. Sums of floating-point numbers do, in their last digits.
    (f"sum(v) OVER (PARTITION BY p) AS a, rank() OVER ({W}) AS b, count(*) OVER (PARTITION BY p) AS c, "
     "count(DISTINCT v) OVER (PARTITION BY p) AS d, min(v) OVER (PARTITION BY p) AS e", 1),
    (f"percent_rank() OVER ({W}) AS a, cume_dist() OVER ({W}) AS b, ntile(2) OVER ({W}) AS c", 1),
    # A frame of its own keeps a function out of the order of others, wherever it stands.
    (f"count(*) OVER (PARTITION BY p) AS a, sum(v) OVER (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND "
     f"UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS b, rank() OVER ({W}) AS c", 2),
    (f"percent_rank() OVER ({W}) AS a, sum(v) OVER (PARTITION BY p ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS b, "
     "max(v) OVER (PARTITION BY p) AS c", 2),
    (f"sum(d) OVER (PARTITION BY p) AS a, rank() OVER ({W}) AS b", 2),
    # Without partitions a function that needs one thread does not take the others along.
    ("sum(v) OVER (ORDER BY id) AS a, rank() OVER (ORDER BY id) AS b, lag(v) OVER (ORDER BY id) AS c", 1),
    ("sum(v) OVER (ORDER BY id) AS a, sum(d) OVER (ORDER BY id) AS b, avg(d) OVER (ORDER BY id) AS c", 2),
])
@pytest.mark.parametrize("threads", [1, 4])
def test_window_functions_share_a_sort(columns, sorts, threads):
    query = f"SELECT id, {columns} FROM t WINDOW w AS ({W})"
    with qe.Session(make_runtime(cpu_threads=threads)) as session, duckdb.connect() as duck:
        duck.register("t", ROWS)
        result = session.sql(query, tables={"t": ROWS}).collect(profile=True)
        table = result.to_arrow().sort_by("id")
        assert table.to_pylist() == duck.execute(query).to_arrow_table().sort_by("id").to_pylist()
        assert [operator["name"] for operator in result.profile.operators].count("Sort") == sorts


@pytest.mark.parametrize("columns, windows", [
    ("percent_rank() OVER (ORDER BY v) AS a", 1),
    ("percent_rank() OVER (ORDER BY v) AS a, cume_dist() OVER (ORDER BY v) AS b, ntile(5) OVER (ORDER BY v, id) AS c", 2),
    ("v * 100 / sum(v) OVER () AS a, row_number() OVER (ORDER BY id) AS b, max(v) OVER () AS c", 1),
    # It goes along with a function that needs one thread too.
    ("sum(d) OVER (ORDER BY id) AS a, sum(v) OVER () AS b", 1),
    # A sum whose last digits depend on the order stays by itself.
    ("sum(v) OVER (ORDER BY id) AS a, sum(d) OVER () AS b", 2),
    ("sum(v) OVER () AS a, count(*) OVER () AS b", 1),
    # The sum needs one thread. The count does not, but a window of its own would cost a second sort.
    ("count(*) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS a, "
     "sum(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS b", 1),
    ("count(*) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS a, "
     "sum(d) OVER (ORDER BY id) AS b, row_number() OVER (ORDER BY id) AS c", 2),
])
@pytest.mark.parametrize("threads", [1, 4])
def test_totals_of_all_rows_need_no_window_of_their_own(columns, windows, threads):
    query = f"SELECT id, {columns} FROM t"
    with qe.Session(make_runtime(cpu_threads=threads)) as session, duckdb.connect() as duck:
        duck.register("t", ROWS)
        result = session.sql(query, tables={"t": ROWS}).collect(profile=True)
        assert result.to_arrow().sort_by("id").to_pylist() == duck.execute(query).to_arrow_table().sort_by("id").to_pylist()
        assert [operator["name"] for operator in result.profile.operators].count("Window") == windows


def test_a_second_sort_takes_few_results_along():
    # row_number() has a window of its own beside the sum of d, which needs one thread. The other two would not need one,
    # but their results would have to go through the second sort. With little memory that means to disk.
    end = "OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)"
    query = f"SELECT id, row_number() OVER (ORDER BY id) AS a, sum(v) {end} AS b, sum(d) {end} AS c, sum(v) OVER () AS e FROM t"
    with qe.Session(make_runtime(cpu_threads=4)) as session, duckdb.connect() as duck:
        duck.register("t", ROWS)
        result = session.sql(query, tables={"t": ROWS}).collect(profile=True)
        assert result.to_arrow().sort_by("id").to_pylist() == duck.execute(query).to_arrow_table().sort_by("id").to_pylist()
        first, second = [op["detail"].split(", ") for op in result.profile.operators if op["name"] == "Sort"]
        assert len(second) == len(first) + 1


def test_sums_to_the_end_fit_although_the_rows_before_do_not():
    # The first two rows together need more than 38 digits, and more than 128 bits. No result does.
    large = Decimal(99 * 10**36)
    t = pa.table({"id": [3, 1, 2], "d": pa.array([-large, large, large], pa.decimal128(38, 0))})
    query = "SELECT id, sum(d) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s FROM t ORDER BY id"
    with qe.Session(make_runtime(cpu_threads=4)) as session:
        assert session.sql(query, tables={"t": t}).collect().to_arrow()["s"].to_pylist() == [large, Decimal(0), -large]


@pytest.mark.parametrize("total", ["count(DISTINCT v)", "sum(DISTINCT v)", "min(p)", "min(d)"])
def test_a_total_that_needs_one_thread_takes_no_other_function_along(total):
    # The sort cannot find such a total, so it keeps a window of its own.
    query = f"SELECT id, sum(v) OVER (ORDER BY id) AS a, {total} OVER () AS b FROM t"
    with qe.Session(make_runtime(cpu_threads=4)) as session, duckdb.connect() as duck:
        duck.register("t", ROWS)
        result = session.sql(query, tables={"t": ROWS}).collect(profile=True)
        assert result.to_arrow().sort_by("id").to_pylist() == duck.execute(query).to_arrow_table().sort_by("id").to_pylist()
        assert [operator["name"] for operator in result.profile.operators].count("Window") == 2
        assert "Window.Rows" in {span["name"] for span in result.profile.spans}


def test_sharing_a_sort_does_not_hide_an_invalid_frame():
    query = f"""SELECT count(*) OVER (PARTITION BY p), rank() OVER ({W}),
                sum(v) OVER (PARTITION BY p RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t"""
    with qe.Session(make_runtime()) as session, pytest.raises(ValueError, match="requires exactly one order key"):
        session.sql(query, tables={"t": ROWS}).collect()


@pytest.mark.parametrize("other", ["sum(d)", "first_value(l)"])
def test_exact_sums_run_on_all_threads_beside_lists(other):
    # The other function needs one thread, so the exact sum has a window, and a sort, of its own.
    # A list that only passes by does not change that.
    t = ROWS.append_column("l", pa.array([[1]] * 12))
    query = f"SELECT id, sum(v) OVER (ORDER BY id) AS a, {other} OVER (ORDER BY id) AS b FROM t"
    with qe.Session(make_runtime(cpu_threads=4)) as session:
        profile = session.sql(query, tables={"t": t}).collect(profile=True).profile
        assert [operator["name"] for operator in profile.operators].count("Sort") == 2


def test_functions_over_one_window_see_tied_rows_in_one_order():
    # The window over j sorts the rows by j. That must not reach the ties of the second function over k.
    t = pa.table({"id": list(range(8)), "k": [1, 1, 1, 1, 2, 2, 2, 2], "j": [2, 1, 2, 1, 2, 1, 2, 1]})
    with qe.Session(make_runtime()) as session:
        rows = session.sql("SELECT id, row_number() OVER (ORDER BY k) AS a, rank() OVER (ORDER BY j) AS b, "
                           "lag(id) OVER (ORDER BY k) AS c FROM t ORDER BY id", tables={"t": t}).collect().to_arrow()
        assert rows["a"].to_pylist() == [1, 2, 3, 4, 5, 6, 7, 8]
        assert rows["c"].to_pylist() == [None, 0, 1, 2, 3, 4, 5, 6]


def test_functions_over_one_window_keep_their_order_of_columns():
    query = f"""SELECT rank() OVER ({W}) AS z, sum(v) OVER ({W} ROWS 1 PRECEDING) AS y, sum(v) OVER ({W}) AS x, id,
                sum(v) OVER ({W} ROWS 1 PRECEDING) + count(*) OVER (PARTITION BY p) AS w
                FROM t QUALIFY row_number() OVER ({W}) < 3 ORDER BY id"""
    with qe.Session(make_runtime()) as session, duckdb.connect() as duck:
        duck.register("t", ROWS)
        result = session.sql(query, tables={"t": ROWS}).collect().to_arrow()
        assert result.column_names == ["z", "y", "x", "id", "w"]
        assert result.to_pylist() == duck.execute(query).to_arrow_table().to_pylist()
