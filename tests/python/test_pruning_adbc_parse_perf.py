"""Expression grouping, Arrow ownership, and catalog snapshots through the SQL frontends."""
from decimal import Decimal

import pyarrow as pa
import pytest

import quixote as qe
import quixote.adbc as adbc
from runtime_factory import make_runtime


@pytest.mark.parametrize("expr, message", [
    ("CAST(txt AS BIGINT)", "invalid cast"),
    ("10 // i", "division by zero"),
    ("abs(n)", "overflow"),
])
def test_unused_checked_expression_runs_only_for_selected_rows(expr, message):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("items", pa.table({"i": [0, 1], "txt": ["bad", "2"], "n": [-(2**63), 4]}))
        statement = f"SELECT i FROM (SELECT i, {expr} AS unused FROM items {{}} ORDER BY i) t"
        with pytest.raises(ValueError, match=message):
            session.sql(statement.format("")).collect()
        assert runtime.stats()["working_live_bytes"] == 0
        result = session.sql(statement.format("WHERE i = 1")).collect()
        assert pa.table(result).to_pydict() == {"i": [1]}
        assert runtime.stats()["working_live_bytes"] == 0


def test_nested_operands_keep_order_and_precedence():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("lists", pa.table({"items": [[4, 5, 6]]}))
        result = session.sql("""
            SELECT 50 - 8 - 3 * 2 + 12 // 3 // 2 AS value,
                   'a' || 'b' || 'c' AS label,
                   NOT (1, 2, 3) != (1, 2, 3) AS same,
                   3 BETWEEN 1 + 1 AND 8 - 4 AND NULL IS NOT TRUE OR false AS ok,
                   'it''s' LIKE 'it%' AND 'x' IS DISTINCT FROM NULL AS matched,
                   items[2] AS element,
                   EXTRACT(month FROM DATE '2025-03-01') AS mon
            FROM lists
        """).collect()
        assert pa.table(result).to_pydict() == {
            "value": [38], "label": ["abc"], "same": [True], "ok": [True],
            "matched": [True], "element": [5], "mon": [3],
        }
        assert runtime.stats()["working_live_bytes"] == 0
        with pytest.raises(ValueError, match="depth limit"):
            session.sql("SELECT 1" + " + 1" * 1001)


def test_keywords_fold_but_identifiers_and_errors_keep_their_spelling():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("Parts", pa.table({"Part": [{"SKU": 42}]}))
        result = session.sql("""
            SeLeCt /* outer /* inner */ */ P.Part.SKU PartCode,
                   .25 AS "Unit""Price", .25e1 AS Scale,
                   STRUCT_PACK(MixedCase := 7) AS Details
            FROM Parts P
        """).collect()
        assert pa.table(result).to_pydict() == {
            "PartCode": [42], 'Unit"Price': [Decimal("0.25")],
            "Scale": [2.5], "Details": [{"MixedCase": 7}],
        }
        assert runtime.stats()["working_live_bytes"] == 0
        with pytest.raises(ValueError, match="unexpected trailing token: 'BadKeyword'"):
            session.sql("SELECT 1; BadKeyword")
        with pytest.raises(ValueError, match="LIMIT"):
            session.sql("SELECT 1 LIMIT 1.0")


@pytest.fixture
def connection():
    pytest.importorskip("adbc_driver_manager.dbapi")
    with adbc.connect(db_kwargs={"quixote.cpu_threads": "1"}) as conn:
        yield conn


def test_ingest_batches_outlive_binding_and_keep_metadata(connection):
    field = pa.field("words", pa.string(), metadata={b"unit": b"label"})
    schema = pa.schema([field, pa.field("n", pa.int64())])
    data = pa.table({"words": ["blue", None, "red"], "n": [1, 2, 3]}, schema=schema)
    with connection.cursor() as cur:
        reader = pa.RecordBatchReader.from_batches(schema, data.to_batches(max_chunksize=1))
        assert cur.adbc_ingest("colors", reader, mode="create") == 3
        assert cur.adbc_ingest("colors", data.slice(1, 1), mode="append") == 1
    del reader, data
    assert connection.adbc_get_table_schema("colors").equals(schema, check_metadata=True)
    with connection.cursor() as cur:
        cur.execute("SELECT words, ? - n * ? - ? AS score FROM colors ORDER BY n", (20, 2, 1))
        held = cur.fetch_arrow_table()
        replacement = pa.table({"words": ["green"], "n": [4]})
        assert cur.adbc_ingest("colors", replacement, mode="replace") == 1
        cur.execute("SELECT * FROM colors")
        assert cur.fetchall() == [("green", 4)]
    assert held.to_pydict() == {"words": ["blue", None, None, "red"], "score": [17, 15, 15, 13]}


def test_filtered_metadata_uses_one_snapshot_and_keeps_column_positions(connection):
    import adbc_driver_manager.dbapi as dbapi

    with connection.cursor() as cur:
        cur.execute('CREATE TABLE "Téam" AS SELECT 1 AS id, 2 AS score')
        cur.execute('CREATE TEMP TABLE "Téam" AS SELECT 3 AS other')
        cur.execute('CREATE VIEW standings AS SELECT * FROM main."Téam"')
        assert connection.adbc_get_table_schema("téAM", catalog_filter="QUIXOTE").names == ["other"]
        assert connection.adbc_get_table_schema("téAM", db_schema_filter="MaIn").names == ["id", "score"]
        with pytest.raises(dbapi.Error, match="table not found"):
            connection.adbc_get_table_schema("Téam", db_schema_filter="")
        with pytest.raises(dbapi.Error, match="table not found"):
            connection.adbc_get_table_schema("Téam", catalog_filter="other", db_schema_filter="main")
        listing = connection.adbc_get_objects(table_name_filter="T_am", column_name_filter="s%")
        cur.execute('DROP TABLE main."Téam"')
    main, temp = listing.read_all().to_pylist()[0]["catalog_db_schemas"]
    table, = main["db_schema_tables"]
    column, = table["table_columns"]
    assert (table["table_name"], column["column_name"], column["ordinal_position"]) == ("Téam", "score", 2)
    assert temp["db_schema_tables"][0]["table_columns"] == []
    # A view whose dependency was dropped still lists its original columns.
    views = connection.adbc_get_objects(table_types_filter=["view"]).read_all().to_pylist()
    main, temp = views[0]["catalog_db_schemas"]
    view, = main["db_schema_tables"]
    assert [c["column_name"] for c in view["table_columns"]] == ["id", "score"]
    assert temp["db_schema_tables"] == []
