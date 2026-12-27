"""Use an installed wheel on a Windows that has no Visual C++ Redistributable, in the container of wheels.yml."""
import os
from pathlib import Path
import tempfile

system = Path(os.environ["SystemRoot"]) / "System32"
assert not (system / "msvcp140.dll").exists(), "this Windows has the Redistributable, so the check would prove nothing"

# Before all other packages: one that brings the DLLs of the Redistributable could hide that ours needs them.
import quixote as qe

path = str(Path(tempfile.mkdtemp()) / "numbers.parquet")
qe.execute(f"COPY (SELECT range AS x FROM range(100000)) TO '{path}' (FORMAT PARQUET)")
total = qe.sql(f"SELECT sum(x) AS total FROM '{path}'").to_arrow()
assert total.to_pydict() == {"total": [4999950000]}, total
try:
    qe.sql("SELECT CAST(s AS INTEGER) AS x FROM (VALUES ('one')) AS t(s)").collect()
except Exception as error:
    assert "invalid cast" in str(error), error
else:
    raise AssertionError("a cast that cannot work gave no error")

import quixote.adbc

with quixote.adbc.connect() as connection, connection.cursor() as cursor:
    cursor.execute("SELECT count(*) AS n FROM read_parquet(?)", (path,))
    assert cursor.fetchone() == (100000,)
    try:
        cursor.execute("SELECT x FROM missing")
    except Exception as error:
        assert "missing" in str(error), error
    else:
        raise AssertionError("a query of a missing table gave no error")
print("QUIXOTE_BARE_WINDOWS_OK", qe.__version__)
