# SPDX-License-Identifier: MIT
"""Which columns of a stored table can have NULLs, as the schema says. tests/sql_templates/create_as.py writes NULLs into them."""

import pyarrow as pa
import quixote as qe


def test_only_declared_columns_refuse_nulls():
    with qe.Session() as session:
        session.execute("CREATE TABLE strict (k INTEGER NOT NULL, s VARCHAR NOT NULL, v INTEGER)")
        session.execute("CREATE TABLE made AS SELECT * FROM strict")
        session.register("host", pa.table({"x": [1]}, schema=pa.schema([pa.field("x", pa.int64(), nullable=False)])))
        for table, nullable in {"strict": [False, False, True], "made": [True, True, True], "host": [False]}.items():
            assert [field.nullable for field in session.sql(f"SELECT * FROM {table}").schema.fields] == nullable, table


def test_parts_of_a_value_can_be_null():
    with qe.Session() as session:
        for value in ("struct_pack(x := 1)", "struct_pack(p := struct_pack(x := 1))", "list(1)"):
            session.execute(f"CREATE OR REPLACE TABLE parts AS SELECT {value} AS v")
            kind = pa.table(session.sql("SELECT v FROM parts").collect()).schema.field("v").type
            assert (kind.field(0) if pa.types.is_struct(kind) else kind.value_field).nullable, value
