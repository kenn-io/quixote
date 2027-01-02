"""A join by texts tells the scan of a Parquet file which keys the table of the application has."""
import array

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")


@pytest.mark.parametrize("outside", [18, 1 << 30, -5])
def test_only_the_texts_of_rows_are_keys(tmp_path, outside):
    """No row has the entries 1 and 2 of the dictionary. The file has the text of the first one in a third page, if it is one: Arrow does
    not promise that they lie within the texts."""
    texts = b"text 0005text 0500text 0977"
    offsets = array.array("i", [0, 9, outside, 18, 27])
    entries = pa.StringArray.from_buffers(4, pa.py_buffer(offsets), pa.py_buffer(texts))
    codes = pa.array([3, 0, None, 0, 3, 0], pa.int32())
    small = pa.table({"k": pa.DictionaryArray.from_arrays(codes, entries, safe=False)})
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        path = tmp_path / "t.parquet"
        session.sql("SELECT 'text ' || lpad(range::VARCHAR, 4, '0') AS k, range AS v FROM range(1000)").write_parquet(
            path, row_group_rows=100, page_rows=10
        )
        session.register("small", small)
        result = session.sql(f"SELECT count(*) AS n, sum(v)::BIGINT AS v FROM '{path}' AS t JOIN small ON t.k = small.k").collect(profile=True)
        assert [tuple(row) for row in result.rows()] == [(5, 3 * 5 + 2 * 977)]
        scan = next(op for op in result.profile.to_dict()["operators"] if op["name"] == "ParquetScan")
        assert scan["rows_out"] == 20, "two pages have a key"
