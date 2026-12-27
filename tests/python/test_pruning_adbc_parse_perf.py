"""Arrow ownership and catalog snapshots through ADBC."""
import pyarrow as pa
import pytest

import quixote.adbc as adbc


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
