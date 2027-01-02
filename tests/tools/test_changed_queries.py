"""What scripts/release/changed_queries.py says about two releases, and the tables that it makes."""
from decimal import Decimal
import importlib.util
from pathlib import Path
import subprocess
import sys

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/release/changed_queries.py"
spec = importlib.util.spec_from_file_location("changed_queries", SCRIPT)
changed_queries = importlib.util.module_from_spec(spec)
spec.loader.exec_module(changed_queries)


@pytest.mark.parametrize(("old", "new", "says"), [
    ([(100, 100)], [(125, 125)], False),
    ([(100, 100)], [(140, 140)], True),
    # More time alone can come from other work on the machine, and more processor time alone from more threads.
    ([(100, 100)], [(140, 100)], False),
    ([(100, 100)], [(100, 140)], False),
    # The times of very short queries say little.
    ([(2, 2)], [(4, 4)], False),
    # One good run is enough.
    ([(100, 100), (100, 100)], [(200, 200), (90, 90)], False),
])
def test_when_a_query_is_slower(old, new, says):
    assert changed_queries.slower(old, new) is says


def test_ways_of_asking_that_do_not_agree():
    answers = {"IN": [[["7"]], [["7"]]], "EXISTS": [[["8"]], [["8"]]], "= ANY": []}
    found = changed_queries.wrong(answers, alike=True)
    assert len(found) == 1 and "IN" in found[0] and "EXISTS" in found[0] and "ANY" not in found[0]
    # With NULL in a key, NOT IN and NOT EXISTS ask for different things.
    assert changed_queries.wrong(answers, alike=False) == []


def test_an_answer_that_changes_from_run_to_run():
    found = changed_queries.wrong({"IN": [[["7"]], [["8"]]], "EXISTS": [[["7"]], [["7"]]]}, alike=False)
    assert len(found) == 1 and found[0].startswith("IN")


def test_the_same_number_in_different_types_is_the_same_answer():
    assert changed_queries.plain(100) == changed_queries.plain(Decimal("100.00")) == changed_queries.plain(100.0) == "100"
    assert changed_queries.plain(0.1 + 0.2) == changed_queries.plain(0.3) == changed_queries.plain(Decimal("0.3"))
    assert changed_queries.plain(None) is None


def test_tables_without_which_nothing_can_run(tmp_path):
    result = subprocess.run([sys.executable, "-I", SCRIPT, "no-python", "no-python", tmp_path], capture_output=True, text=True)
    assert result.returncode == 2 and "lineitem" in result.stderr and "generate.py" in result.stderr


def test_each_form_of_the_tables_keeps_the_partners_of_a_join(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pytest.importorskip("numpy")
    import pyarrow.parquet as pq

    source, folder = tmp_path / "source", tmp_path / "forms"
    source.mkdir()
    folder.mkdir()
    rows = 400
    for name, columns in changed_queries.COLUMNS.items():
        # Each key of the lines is one of 1 to 4, and the other tables have a row for each of these.
        here = rows if name == "lineitem" else 4
        pq.write_table(pa.table({column: [i % 4 + 1 for i in range(here)] for column in columns}), source / f"{name}.parquet")
    changed_queries.make(source, folder)

    def column(form, table, name):
        return pq.read_table(folder / form / f"{table}.parquet")[name]

    for form in changed_queries.FORMS:
        parts, lines = column(form, "part", "p_partkey").to_pylist(), column(form, "lineitem", "l_partkey").to_pylist()
        assert len(lines) == rows and None not in parts and set(lines) - {None} == set(parts)
    assert sorted(column("keys with gaps", "orders", "o_orderkey").to_pylist()) == [1000, 2000, 3000, 4000]
    assert column("DECIMAL keys", "orders", "o_orderkey").type == pa.decimal128(38, 0)
    assert column("as they are", "lineitem", "l_partkey").null_count == 0 < column("1 % NULLs", "lineitem", "l_partkey").null_count < rows / 10
    plain, mixed = (column(form, "lineitem", "l_partkey").to_pylist() for form in ("as they are", "random order"))
    assert plain != mixed and sorted(plain) == sorted(mixed)
