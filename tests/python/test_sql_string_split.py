# SPDX-License-Identifier: MIT
"""string_split(text, separator), compared with DuckDB."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

WORDS = ["a,b,c", "", None, ",", "a,,b,", "no separator", "ä,ö;日本", "a--b---c", "x", ",a"]
T = pa.table(
    {
        "id": pa.array(range(len(WORDS)), pa.int32()),
        "s": pa.array(WORDS),
        "large": pa.array(WORDS, pa.large_string()),
        "sep": pa.array([",", ",", ",", None, ",", "", ";", "--", "xyz", ""]),
    }
).slice(1)  # so that nothing starts at the front of its buffer


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        yield con


def column(result):
    result = pa.table(result)
    result.validate(full=True)
    return result.column(0).to_pylist()


@pytest.mark.parametrize("separator", ["','", "'--'", "''", "'本'", "sep", "NULL", "',' || ''", "'a,b'"])
@pytest.mark.parametrize("text", ["s", "large", "s || ',z'", "'x,y'", "coalesce(s, '-')", "CASE WHEN id > 4 THEN s END"])
def test_parts(session, duck, text, separator):
    query = f"SELECT string_split({text}, {separator}) FROM t"
    assert column(session.sql(query).collect()) == column(duck.sql(query).to_arrow_table())


@pytest.mark.parametrize(
    "value",
    [
        "str_split(s, ',')", "split(s, ',')", "string_to_array(s, ',')", "string_split(NULL, ',')", "string_split('', '')",
        "string_split(s, ',')[2]", "string_split(s, ',')[-1]", "string_split(s, ',')[2:]", "len(string_split(s, ','))",
        "list_contains(string_split(s, ','), 'b')", "string_split(s, ',') = ['', '']", "string_split(string_split(s, ',')[1], '-')",
        "[string_split(s, ','), ['q']]", "TRY_CAST(string_split(s, ',') AS INTEGER[])",
    ],
)
def test_names_and_other_operations(session, duck, value):
    query = f"SELECT {value} FROM t"
    assert column(session.sql(query).collect()) == column(duck.sql(query).to_arrow_table())


def test_in_other_clauses(session, duck):
    for query in (
        "SELECT id FROM t WHERE string_split(s, ',')[1] = 'a' ORDER BY id",
        "SELECT string_split(s, ',')[1] AS first, count(*) FROM t GROUP BY first ORDER BY first",
        "SELECT list(string_split(s, ',') ORDER BY id) FROM t",
        # No column is a list here.
        "SELECT min(string_split(s, ',')) FROM t",
        "SELECT max(string_split(s, ',')) FROM t GROUP BY id > 5 ORDER BY 1",
    ):
        assert column(session.sql(query).collect()) == column(duck.sql(query).to_arrow_table())


def test_a_null_text_hides_an_error_in_the_separator(session):
    split = "string_split(CASE WHEN id = 1 THEN 'a1b' END, (1 // (id - {}))::VARCHAR)"
    query = f"SELECT {split.format(2)} AS x FROM t WHERE id IN (2, 5) ORDER BY id"
    assert column(session.sql(query).collect()) == [None, None]
    with pytest.raises(ValueError, match="division"):
        session.sql(f"SELECT {split.format(1)} FROM t WHERE id = 1").collect()


def test_types_and_python(session):
    result = pa.table(session.sql("SELECT string_split(s, ','), string_split(large, ',') FROM t").collect())
    assert result.schema.types == [pa.list_(pa.string()), pa.list_(pa.large_string())]
    query = session.sql("SELECT s, sep FROM t").select(
        qe.col("s").split(",").alias("fixed"), qe.col("s").split(qe.col("sep")).list_length().alias("n")
    )
    assert pa.table(query.collect()).column("fixed").to_pylist()[:3] == [[""], None, ["", ""]]
    assert pa.table(query.collect()).column("n").to_pylist() == [1, None, 1, 4, 12, 2, 3, 1, 2]


@pytest.mark.parametrize(
    ("call", "message"),
    [
        ("string_split(id, ',')", "string_split requires a string, got int32"),
        ("string_split(s, id)", "string_split requires a string, got int32"),
        ("string_split(s)", "requires a string and a separator"),
        ("split(s, ',', 2)", "requires a string and a separator"),
    ],
)
def test_errors(session, call, message):
    with pytest.raises((ValueError, TypeError), match=message):
        session.sql(f"SELECT {call} FROM t").collect()
