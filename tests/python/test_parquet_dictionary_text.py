# SPDX-License-Identifier: MIT
"""String dictionaries of Parquet files must be valid UTF-8."""
import os

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

INVALID = {
    "continuation": b"\x80", "no_character": b"\xff\xfe", "truncated_2": b"\xc3", "truncated_3": b"\xe2\x82", "truncated_4": b"\xf0\x9f\x98",
    "overlong_2": b"\xc0\xaf", "overlong_3": b"\xe0\x9f\xbf", "overlong_4": b"\xf0\x8f\xbf\xbf",
    "surrogate_first": b"\xed\xa0\x80", "surrogate_last": b"\xed\xbf\xbf", "above_10ffff": b"\xf4\x90\x80\x80", "five_bytes": b"\xf8\x88\x80\x80\x80",
}
VALID = ["", "a", "é", "\x7f", "\x80", "\u07ff", "\u0800", "\ud7ff", "\ue000", "\uffff", "\U00010000", "\U0010ffff", "x" * 40_000,
         "é" * 20_000, *("y" * n + "😀" for n in range(120, 136)), *(f"plain {i}" for i in range(3000))]


def _array(values):
    """Strings with the given bytes, valid or not."""
    ends = [0]
    for value in values:
        ends.append(ends[-1] + len(value))
    return pa.Array.from_buffers(pa.string(), len(values), [None, pa.array(ends, pa.int32()).buffers()[1], pa.py_buffer(b"".join(values))])


def _write(path, values, wrap=lambda array: array, **options):
    array = wrap(_array(values))
    pq.write_table(pa.table({"name": array, "i": range(len(array))}), path, write_statistics=False, **options)
    return str(path)


def _accepts(call):
    try:
        call()
        return True
    except (ValueError, duckdb.Error, pa.ArrowInvalid):
        return False


QUERIES = ["SELECT name FROM t", "SELECT count(*) FROM t WHERE name <> 'b'", "SELECT name FROM t WHERE name LIKE '%a%'",
           "SELECT sum(octet_length(name)) FROM t",
           # No entry passes this filter, so the scan would skip the pages.
           "SELECT i FROM t WHERE name = 'absent'",
           # These filters run on the entries. The cast would fail on its own, and
           # the last one would leave out the row with the invalid string.
           "SELECT count(*) FROM t WHERE substr(name, 1, 1) = 'b'", "SELECT count(*) FROM t WHERE CAST(name AS INTEGER) = 1",
           "SELECT octet_length(name) FROM t WHERE i = 0 AND upper(name) = 'A'",
           "SELECT name, count(*) FROM t GROUP BY name", "SELECT i FROM t WHERE name IS NOT NULL ORDER BY name LIMIT 1"]


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("name", INVALID)
def test_every_use_of_the_column_reports_it(tmp_path, name, version):
    path = _write(tmp_path / "t.parquet", [b"a", b"b", b"a" + INVALID[name], b"b"], data_page_version=version)
    assert not _accepts(lambda: duckdb.sql(f"SELECT name FROM '{path}'").fetchall())
    assert not _accepts(lambda: pq.read_table(path).validate(full=True))
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", path)
        for sql in QUERIES:
            with pytest.raises(ValueError, match='column "name" has a string that is not valid UTF-8, in file ".*t.parquet"'):
                session.sql(sql).collect()
        assert pa.table(session.sql("SELECT i FROM t WHERE i > 1").collect())["i"].to_pylist() == [2, 3]


def test_strings_that_are_only_valid_when_joined(tmp_path):
    for i, values in enumerate(([b"a\xc3", b"\xa9b"], [b"\xe2\x82", b"\xac"], [b"\xf0\x9f", b"", b"\x98\x80"], [b"\xc3", b"\xa9" * 9000])):
        path = _write(tmp_path / f"{i}.parquet", values)
        assert not _accepts(lambda: duckdb.sql(f"SELECT name FROM '{path}'").fetchall())
        with make_runtime() as rt, qe.Session(rt) as session:
            session.register("t", path)
            with pytest.raises(ValueError, match="not valid UTF-8"):
                session.sql("SELECT name FROM t").collect()


@pytest.mark.parametrize("position", [0, 1500, len(VALID)])
def test_a_large_dictionary(tmp_path, position):
    # Entries longer than the block that is checked at a time lie among short ones.
    good = [value.encode() for value in VALID]
    bad = good[:position] + [b"z" * 9000 + b"\xe2\x82"] + good[position:]
    with make_runtime() as rt, qe.Session(rt) as session:
        for options in (dict(), dict(compression="NONE", data_page_version="2.0")):
            session.register("t", _write(tmp_path / "good.parquet", good, **options))
            result = pa.table(session.sql("SELECT name FROM t").collect())
            result.validate(full=True)
            assert result["name"].to_pylist() == VALID
            session.register("t", _write(tmp_path / "bad.parquet", bad, **options))
            with pytest.raises(ValueError, match="not valid UTF-8"):
                session.sql("SELECT i FROM t WHERE name = 'a'").collect()


@pytest.mark.parametrize("wrap", [
    lambda a: a.cast(pa.large_string(), safe=False),
    lambda a: pa.ListArray.from_arrays(pa.array([0, 2, 2, 4], pa.int32()), a),
    lambda a: pa.StructArray.from_arrays([a, pa.array(range(4))], ["text", "n"]),
], ids=["large_string", "list", "struct"])
def test_other_types_that_hold_strings(tmp_path, wrap):
    for values, valid in (([b"a", b"b", b"\xff", b"b"], False), ([b"a", b"", "é".encode(), b"b"], True)):
        path = _write(tmp_path / "t.parquet", values, wrap)
        with make_runtime() as rt, qe.Session(rt) as session:
            read = lambda: pa.table(session.scan_parquet(path).select("name").collect())
            assert _accepts(lambda: duckdb.sql(f"SELECT name FROM '{path}'").fetchall()) == valid
            if valid:
                assert read()["name"].to_pylist() == wrap(_array(values)).to_pylist()
            else:
                with pytest.raises(ValueError, match='column "name"'):
                    read()


def test_an_entry_that_no_row_uses(tmp_path):
    # Like DuckDB, the scan checks a dictionary when it reads one, not the rows.
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"name": ["a", "~", "b", "b"]}), path, compression="NONE", write_statistics=False)
    data = bytearray(path.read_bytes())
    chunk = pq.read_metadata(path).row_group(0).column(0)
    end = chunk.dictionary_page_offset + chunk.total_compressed_size
    ids = data.index(bytes([0b10100100]), chunk.data_page_offset, end)  # Two bits a row: 0, 1, 2, 2.
    data[ids] = 0b10100000
    data[data.index(b"~")] = 0xff
    path.write_bytes(data)
    assert not _accepts(lambda: duckdb.sql(f"SELECT name FROM '{path}'").fetchall())
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", str(path))
        with pytest.raises(ValueError, match="not valid UTF-8"):
            session.sql("SELECT name FROM t").collect()


def test_lengths_that_are_not_text(tmp_path):
    # The bytes of a length such as 128 or 65,535 are no text themselves, also at
    # the start of a block of 8,192 bytes, which these entries fill exactly.
    sizes = [128, 255, 0, 8188, 8189, 8187, 128, 65_535, 8192, 200]
    values = [chr(97 + i) * size for i, size in enumerate(sizes)] + ["é" * 4094, "b"]
    path = _write(tmp_path / "t.parquet", [v.encode() for v in values])
    with make_runtime() as rt, qe.Session(rt) as session:
        assert pa.table(session.scan_parquet(path).select("name").collect())["name"].to_pylist() == values


@pytest.mark.parametrize("sql", ["SELECT name FROM t", "SELECT count(*) FROM t WHERE name <> 'a'"])
def test_a_wrong_count_is_still_reported_as_one(tmp_path, sql):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"name": ["aa", "bb", "aa"]}), path, compression="NONE", write_statistics=False)
    data = path.read_bytes()
    # The Thrift header ends with the entry count, the encoding and two stops.
    count = data.index(b"\x4c\x15\x04\x15\x00") + 2
    with make_runtime() as rt, qe.Session(rt) as session:
        for entries, length, error in ((1, 2, "trailing PLAIN string data"), (3, 2, "invalid PLAIN string length"),
                                       (2, 9, "truncated PLAIN string"), (4, 1, "invalid PLAIN string count")):
            page = data[:count] + bytes([entries * 2]) + data[count + 1:]
            path.write_bytes(page.replace(b"\x02\0\0\0bb", bytes([length]) + b"\0\0\0bb"))
            session.register("t", str(path))
            with pytest.raises(ValueError, match=error):
                session.sql(sql).collect()


def test_binary_columns_are_not_text(tmp_path):
    path = str(tmp_path / "t.parquet")
    values = [b"a", *INVALID.values(), b"a"]
    pq.write_table(pa.table({"name": pa.array(values, pa.binary()), "large": pa.array(values, pa.large_binary())}), path)
    with make_runtime() as rt, qe.Session(rt) as session:
        result = pa.table(session.scan_parquet(path).collect())
        assert result["name"].to_pylist() == result["large"].to_pylist() == values
