"""The plan of NOT EXISTS. tests/sql_templates/tokens.py has the text that follows a value."""
import pyarrow as pa
import quixote as qe
from runtime_factory import make_runtime


def test_sql_not_exists_is_still_an_anti_join():
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        for name in ("t", "u"):
            session.register(name, pa.table({"k": pa.array([1, None, 3], pa.int64())}))
        exists = "EXISTS (SELECT 1 FROM u WHERE u.k = t.k)"
        assert "anti join" in session.sql(f"SELECT k FROM t WHERE NOT {exists}").explain()
        assert "semi join" in session.sql(f"SELECT k FROM t WHERE NOT NOT {exists}").explain()
