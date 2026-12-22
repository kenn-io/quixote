"""Filter strings whose bytes are adjacent in the page, with no length between them."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

# Neighbors spell "google" across a boundary, also across an empty or a null value.
CYCLE = ["goo", "gle", "", "google", "xgoo", None, "gle.org", "a google b google", "goog", None, "le",
         "https://www.example.org/a/long/path/that/does/not/fit/in/one/vector/google", "GOOGLE", "ogoogl", "e"]
CONDITIONS = {
    "s LIKE '%google%'": lambda v: "google" in v,
    "s NOT LIKE '%google%'": lambda v: "google" not in v,
    "s LIKE 'goo%'": lambda v: v.startswith("goo"),
    "s LIKE '%gle'": lambda v: v.endswith("gle"),
    "s = ''": lambda v: v == "",
    "s <> ''": lambda v: v != "",
    "s = 'google'": lambda v: v == "google",
    "s IN ('gle', 'goog', 'absent')": lambda v: v in ("gle", "goog"),
    "s LIKE '%google%' AND s <> 'google'": lambda v: "google" in v and v != "google",
    "s = 'absent'": lambda v: False,
}


@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("string_type", [pa.string(), pa.large_string()])
@pytest.mark.parametrize("writer", ["pyarrow", "duckdb"])
def test_filters_on_delta_length_strings(tmp_path, writer, string_type, nullable):
    # The cycle has 15 values, or 13 without the nulls. Both are odd, so 1,000 rows put
    # every value at every position of a 64-row word.
    values = [v for v in CYCLE if nullable or v is not None] * 80
    values = values[:1000]
    table = pa.table({"s": pa.array(values, string_type), "id": pa.array(range(len(values)), pa.int32()),
                      "other": pa.array([f"payload {i * 7919}" for i in range(len(values))], string_type)})
    path = tmp_path / "strings.parquet"
    if writer == "pyarrow":
        # Small pages of three widths end at different rows, so one filter batch spans several.
        pq.write_table(table, path, use_dictionary=False, data_page_size=1500, write_batch_size=37,
                       column_encoding={"s": "DELTA_LENGTH_BYTE_ARRAY", "other": "DELTA_LENGTH_BYTE_ARRAY"})
    else:
        import duckdb

        with duckdb.connect() as db:
            db.from_arrow(table).to_view("source")
            db.execute(f"COPY source TO '{path}' (FORMAT PARQUET, PARQUET_VERSION V2, DICTIONARY_SIZE_LIMIT 1)")
    metadata = pq.read_metadata(path).row_group(0)
    assert "DELTA_LENGTH_BYTE_ARRAY" in metadata.column(0).encodings
    expected = pa.table({"s": pa.array(values), "id": table["id"], "other": table["other"].cast(pa.string())})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        assert pa.table(session.sql("SELECT * FROM t").collect()).cast(expected.schema).equals(expected)
        for condition, matches in CONDITIONS.items():
            rows = [i for i, v in enumerate(values) if v is not None and matches(v)]
            assert pa.table(session.sql(f"SELECT COUNT(*) FROM t WHERE {condition}").collect())[0].to_pylist() == [len(rows)]
            got = pa.table(session.sql(f"SELECT id, other FROM t WHERE {condition}").collect())
            assert got["id"].to_pylist() == rows, condition
            assert got["other"].to_pylist() == [f"payload {i * 7919}" for i in rows], condition
            got = pa.table(session.sql(f"SELECT s, id FROM t WHERE {condition}").collect())
            assert got["s"].to_pylist() == [values[i] for i in rows], condition
            # The second filter starts from the rows that the first one left.
            rows = [i for i in rows if "7" in str(i * 7919)]
            got = pa.table(session.sql(f"SELECT s, id FROM t WHERE other LIKE '%7%' AND {condition}").collect())
            assert got["id"].to_pylist() == rows, condition
            assert got["s"].to_pylist() == [values[i] for i in rows], condition
