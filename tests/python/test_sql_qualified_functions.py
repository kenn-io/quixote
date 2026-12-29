# SPDX-License-Identifier: MIT
"""Calls of functions in FROM with the name of a schema. tests/sql_templates/column_lists.py has their answers."""
import os

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_only_a_list_of_names_is_taken_for_one():
    # The message of such a call goes on with how to name the columns of a table.
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"a": [1], "b": [10]}))
        for call in ("t(1)", "main.t(1)", "main.t()", "main.t(a.x)", "main.t(x + 1)", "main.nosuch(3)", "nosuch(3)", "nosuch.main.range(3)"):
            with pytest.raises(NotImplementedError, match=r"unknown table function: [a-z.]+\n"):
                session.sql(f"SELECT * FROM {call}")


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_parameters_beside_a_file_that_is_not_known():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        joined = cursor.adbc_prepare("SELECT count(*) FROM main.read_parquet(?) p JOIN main.range(?) r ON TRUE")
        assert joined.types == [pa.string(), pa.int64()]
