"""A Stream as the input of a query on its own runtime: an error that says what to do and leaves the stream as it is."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = pa.table({"a": [1, 2, 3], "b": [4, 5, 6]})


def from_python_tables(session, stream):
    return session.sql("FROM stream", python_tables=True)


USES = {
    "from_arrow": lambda session, stream: session.from_arrow(stream),
    "register": lambda session, stream: session.register("t", stream),
    "register with a key": lambda session, stream: session.register("t", stream, primary_key="a"),
    "tables": lambda session, stream: session.sql("FROM x", tables={"x": stream}),
    "execute": lambda session, stream: session.execute("CREATE OR REPLACE TABLE t AS FROM x", tables={"x": stream}).table,
    "python_tables": from_python_tables,
}


@pytest.fixture
def runtime():
    with make_runtime(cpu_threads=2) as runtime:
        yield runtime


@pytest.mark.parametrize("same_session", [True, False], ids=["same-session", "other-session"])
@pytest.mark.parametrize("use", USES)
def test_the_error_says_what_to_do(runtime, use, same_session):
    with qe.Session(runtime) as session, qe.Session(runtime) as other:
        session.register("t", ROWS.slice(0, 1))
        with (session if same_session else other).from_arrow(ROWS).stream() as stream:
            with pytest.raises(ValueError, match=r"same runtime; use the result of collect\(\) instead"):
                USES[use](session, stream)
            assert pa.Table.from_batches([pa.record_batch(batch) for batch in stream]).equals(ROWS)
        assert pa.table(session.sql("FROM t").collect()).equals(ROWS.slice(0, 1))


@pytest.mark.parametrize("use", USES)
def test_what_the_error_says_works(runtime, use):
    with qe.Session(runtime) as session, qe.Session(runtime) as other:
        query = USES[use](session, other.from_arrow(ROWS).collect())
        assert pa.table((query or session.sql("FROM t")).collect()).equals(ROWS)
        if use != "from_arrow":  # That is for data. A query is one already.
            query = USES[use](session, session.sql("SELECT * FROM r", tables={"r": ROWS}))
            assert pa.table((query or session.sql("FROM t")).collect()).equals(ROWS)


@pytest.mark.parametrize("use", USES)
def test_a_stream_of_another_runtime(runtime, use):
    with qe.Session(runtime) as session, make_runtime(cpu_threads=1) as second, qe.Session(second) as other:
        query = USES[use](session, other.from_arrow(ROWS).stream())
        assert pa.table((query or session.sql("FROM t")).collect()).equals(ROWS)


def test_a_closed_stream(runtime):
    with qe.Session(runtime) as session:
        stream = session.from_arrow(ROWS).stream()
        stream.close()
        with pytest.raises(ValueError, match="closed or exported"):
            session.from_arrow(stream)


def test_a_stream_inside_a_reader(runtime):
    # The reader does not tell what is in it, so this comes only when the query runs.
    with qe.Session(runtime) as session:
        query = session.from_arrow(pa.RecordBatchReader.from_stream(session.from_arrow(ROWS).stream()))
        with pytest.raises(ValueError, match="same runtime; collect what that query reads before it starts"):
            query.collect()
