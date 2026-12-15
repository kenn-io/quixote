"""SQL version() built-in."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_sql_version_returns_package_version():
    tbl = pa.table({"i": pa.array([1, 2, 3], pa.int64())})
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("tbl", tbl)

        got = pa.table(session.sql("SELECT version() AS v, typeof(version()) AS t").collect())
        assert got.schema.field("v").type in (pa.string(), pa.large_string())
        assert got.to_pydict() == {"v": [qe.__version__], "t": ["VARCHAR"]}

        # Case-insensitive, constant per row, and usable inside expressions.
        per_row = pa.table(session.sql(
            "SELECT i, VERSION() = version() AS same, length(version()) AS n FROM tbl ORDER BY i"
        ).collect()).to_pydict()
        assert per_row == {"i": [1, 2, 3], "same": [True] * 3, "n": [len(qe.__version__)] * 3}

        # A column named version is still a column; only the call form is the function.
        session.register("cols", pa.table({"version": pa.array(["x"], pa.string())}))
        assert pa.table(session.sql("SELECT version FROM cols").collect()).to_pydict() == {"version": ["x"]}

        with pytest.raises(ValueError, match="(?i)version takes no arguments"):
            session.sql("SELECT version(1)").collect()
