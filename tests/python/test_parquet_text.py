# SPDX-License-Identifier: MIT
"""Text in Parquet files must be valid UTF-8, whatever page holds it and whatever reads it."""
import os
import random
import re

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from test_parquet_dictionary_text import INVALID, _accepts

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS, GROUP, BAD = 6000, 1500, 4321
MESSAGE = 'Parquet column "name" has a string that is not valid UTF-8, in file ".*bad.parquet"'
ENCODINGS = {
    "dictionary": dict(use_dictionary=["name"]),
    "plain": dict(use_dictionary=False),
    "delta_length": dict(use_dictionary=False, column_encoding={"name": "DELTA_LENGTH_BYTE_ARRAY"}),
    "delta_prefix": dict(use_dictionary=False, column_encoding={"name": "DELTA_BYTE_ARRAY"}),
}


def _strings(values, type=pa.string()):
    """An array of these bytes, valid or not. None is null."""
    ends, bits = [0], bytearray((len(values) + 7) // 8)
    for i, value in enumerate(values):
        ends.append(ends[-1] + len(value or b""))
        bits[i // 8] |= (value is not None) << (i % 8)
    offsets = pa.array(ends, pa.int64() if type == pa.large_string() else pa.int32()).buffers()[1]
    validity = pa.py_buffer(bytes(bits)) if None in values else None
    return pa.Array.from_buffers(type, len(values), [validity, offsets, pa.py_buffer(b"".join(v or b"" for v in values))])


def _value(i):
    # A few long values and many that are not ASCII. Lengths go past 128, whose
    # first byte is no ASCII character.
    return (f"{i % 700} straße {'жизнь ' * (i % 5)}" + "x" * (i % 150)).encode()


def _table(damage=None, *, nulls=False, type=pa.string()):
    values = [None if nulls and i % 7 == 0 else _value(i) for i in range(ROWS)]
    if damage is not None:
        values[BAD] = _value(BAD) + damage
    return pa.table({
        "name": _strings(values, type), "i": pa.array(range(ROWS), pa.int64()),
        "near": pa.array([abs(i - BAD) for i in range(ROWS)], pa.int64()),
        "few": pa.array([i % 500 == BAD % 500 for i in range(ROWS)]),
        "word": pa.array([f"word {i % 50}" for i in range(ROWS)]),
    })


def _write(path, table, encoding, version="2.0"):
    # Small pages, and four row groups for several threads to share.
    pq.write_table(table, path, row_group_size=GROUP, data_page_size=8192, data_page_version=version,
                   write_statistics=["i", "near", "few"], **ENCODINGS[encoding])
    return str(path)


# Every way for text to leave the scan. Each query must need the damaged string.
USES = {
    "result": "SELECT name FROM t",
    "filter_on_it": "SELECT name FROM t WHERE name LIKE '%stra%'",
    "filter_on_another": "SELECT name FROM t WHERE i > 4000",
    "searched_after_another": "SELECT name FROM t WHERE word LIKE '%21%' AND name NOT LIKE '%absent%'",
    "group_key": "SELECT name, count(*) FROM t GROUP BY name",
    "two_group_keys": "SELECT name, few, count(*) FROM t GROUP BY name, few",
    "distinct": "SELECT count(DISTINCT name) FROM t",
    "group_value": "SELECT few, min(name), max(name) FROM t GROUP BY few",
    "join_key": "SELECT count(*) FROM t JOIN other ON t.name = other.word",
    "join_build_key": "SELECT count(*) FROM other JOIN t ON t.name = other.word",
    "join_payload": "SELECT name FROM t JOIN numbers ON t.i = numbers.n",
    "gathered_for_a_join": "SELECT max(name) FROM t JOIN numbers ON t.i = numbers.n WHERE few",
    "sort_key": "SELECT i FROM t ORDER BY name, i",
    "sort_payload": "SELECT name FROM t ORDER BY near",
    "top_k_key": "SELECT i FROM t ORDER BY name LIMIT 5",
    "top_k_fetched_late": "SELECT name FROM t ORDER BY near LIMIT 3",
    "top_k_with_a_filter": "SELECT name FROM t WHERE few ORDER BY near LIMIT 3",
    "top_k_with_a_filter_on_it": "SELECT name FROM t WHERE name LIKE '%stra%' ORDER BY near LIMIT 3",
    "top_k_of_many": "SELECT name, i FROM t ORDER BY near LIMIT 2000",
    "window_key": "SELECT i, row_number() OVER (PARTITION BY name ORDER BY i) FROM t",
    "union": "SELECT name FROM t UNION SELECT word FROM other",
    "characters": "SELECT sum(length(name)) FROM t",
    "changed": "SELECT upper(name) FROM t",
    "built": "SELECT name || '!' FROM t",
    "cut": "SELECT substr(name, 2, 3) FROM t",
    "replaced": "SELECT regexp_replace(name, 'a', 'b') FROM t",
    "compared_after_a_change": "SELECT count(*) FROM t WHERE lower(name) = 'a'",
    "aggregated_text": "SELECT string_agg(name, ',' ORDER BY i) FROM t",
    "conditional": "SELECT CASE WHEN few THEN name ELSE 'x' END FROM t",
}


def _sessions(path):
    for threads in (1, 4):
        with qe.Runtime(cpu_threads=threads, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="1 GiB") as session:
            session.register("t", path)
            session.register("other", pa.table({"word": [_value(i).decode() for i in range(0, 700, 3)]}))
            session.register("numbers", pa.table({"n": pa.array(range(ROWS), pa.int64())}))
            yield threads, session


@pytest.mark.parametrize("type", [pa.string(), pa.large_string()], ids=str)
@pytest.mark.parametrize("nulls", [False, True], ids=["required", "nulls"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("encoding", ENCODINGS)
def test_damaged_text_never_leaves_the_scan(tmp_path, encoding, version, nulls, type):
    good = _write(tmp_path / "good.parquet", _table(nulls=nulls, type=type), encoding, version)
    bad = _write(tmp_path / "bad.parquet", _table(b"\xff", nulls=nulls, type=type), encoding, version)
    for threads, session in _sessions(bad):
        for use, sql in USES.items():
            with pytest.raises(ValueError, match=MESSAGE):
                session.sql(sql).collect()
                pytest.fail(f"{use} with {threads} threads")
        assert session.runtime.stats()["working_live_bytes"] == 0
    for _, session in _sessions(good):
        for sql in USES.values():
            session.sql(sql).collect()
        assert pa.table(session.sql("SELECT name FROM t").collect())["name"].to_pylist() == \
            _table(nulls=nulls, type=type)["name"].to_pylist()


def test_the_files_have_the_encodings_they_claim(tmp_path):
    for encoding, expected in {"dictionary": "RLE_DICTIONARY", "plain": "PLAIN", "delta_length": "DELTA_LENGTH_BYTE_ARRAY",
                               "delta_prefix": "DELTA_BYTE_ARRAY"}.items():
        chunk = pq.read_metadata(_write(tmp_path / "t.parquet", _table(), encoding)).row_group(0).column(0)
        assert expected in chunk.encodings and chunk.has_dictionary_page == (encoding == "dictionary")


@pytest.mark.parametrize("encoding", ENCODINGS)
@pytest.mark.parametrize("threads", [1, 4])
def test_every_way_out_of_the_engine(tmp_path, encoding, threads):
    path = _write(tmp_path / "bad.parquet", _table(b"\xc3"), encoding)
    with qe.Runtime(cpu_threads=threads, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="1 GiB") as session:
        query = lambda: session.scan_parquet(path).select("name")
        def stream():
            with query().stream() as stream:
                pa.RecordBatchReader.from_stream(stream).read_all()
        ways = [query().collect, query().to_arrow, stream, lambda: query().write_parquet(tmp_path / "copy.parquet")]
        if os.environ.get("QUIXOTE_TEST_VORTEX"):
            ways.append(lambda: query().write_vortex(tmp_path / "copy.vortex"))
        for way in ways:
            with pytest.raises((ValueError, pa.ArrowException), match=MESSAGE):
                way()
        assert sorted(p.name for p in tmp_path.iterdir()) == ["bad.parquet"]


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_through_adbc(tmp_path, encoding):
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc
    path = _write(tmp_path / "bad.parquet", _table(b"\xc3"), encoding)
    with quixote.adbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as connection, connection.cursor() as cursor:
        with pytest.raises(Exception, match=MESSAGE):
            cursor.execute(f"SELECT name FROM read_parquet('{path}')")
            cursor.fetch_arrow_table()


@pytest.mark.parametrize("damage", INVALID)
def test_every_kind_of_damage(tmp_path, damage):
    for encoding in ENCODINGS:
        for value in (INVALID[damage], b"abc" + INVALID[damage], INVALID[damage] + b"abc", "é".encode() * 90 + INVALID[damage]):
            table = pa.table({"name": _strings([b"a", b"b" * 200, value, b"", b"c"])})
            path = _write(tmp_path / "bad.parquet", table.append_column("i", pa.array(range(5))).append_column(
                "near", pa.array(range(5))).append_column("few", pa.array([True] * 5)), encoding)
            assert not _accepts(lambda: duckdb.sql(f"SELECT name FROM '{path}'").fetchall())
            with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
                for query in (session.scan_parquet(path), session.scan_parquet(path).filter(qe.col("i") == 2)):
                    with pytest.raises(ValueError, match=MESSAGE):
                        query.select("name").collect()


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_every_string_of_a_batch_counts(tmp_path, encoding):
    # The check takes 64 strings at a time.
    for row in (0, 1, 63, 64, 127, 128, 129):
        values = [f"value {i}".encode() for i in range(130)]
        values[row] = b"\xe2\x82"
        table = pa.table({"name": _strings(values), "i": range(130), "near": range(130), "few": [True] * 130})
        path = _write(tmp_path / "bad.parquet", table, encoding)
        with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
            with pytest.raises(ValueError, match=MESSAGE):
                session.scan_parquet(path).select("name").collect()


def _is_text(value):
    try:
        value.decode("utf-8")
        return True
    except UnicodeDecodeError:
        return False


def _random_text(rng):
    """Text that changes between characters of one to four bytes, often with one damaged spot."""
    whole = ["a", "x" * 40, "é", "ж" * 20, "жизнь ", "€", "“" * 12, "😀", "\x7f\x80\u07ff\u0800\ud7ff\ue000\uffff\U00010000\U0010ffff"]
    pieces = [rng.choice(whole).encode() for _ in range(rng.randrange(1, 14))]
    if rng.random() < .6:
        pieces.insert(rng.randrange(len(pieces) + 1), rng.choice([*INVALID.values(), b"\xc1\xbf", b"\xe2", b"\xf0", b"\xff"]))
    return b"".join(pieces)


def _text_around_a_block_end():
    """Damage and whole characters that end at, or cross, the end of a block of 64 bytes, between texts of each kind."""
    # The last kind has one longer character, but none in the vector at the end of the block.
    for first, fill in (("", "a"), ("", "é"), ("", "€"), ("€", "é")):
        for start in range(60, 65):
            count, pad = divmod(start - len(first.encode()), len(fill.encode()))
            before = first.encode() + b"a" * pad + fill.encode() * count
            for middle in [*INVALID.values(), b"\xc1", b"\xe2", b"\xf0", "é".encode(), "€".encode(), "😀".encode()]:
                for after in ("", "b" * 70, "é" * 40, "€" * 30):
                    yield before + middle + after.encode()


def test_text_against_the_decoder_of_python(tmp_path):
    # The check has separate code for ASCII, for two-byte and for longer characters,
    # and for each kind of processor. Rows are read one at a time.
    rng = random.Random(3)
    values = [*_text_around_a_block_end(), *(_random_text(rng) for _ in range(500))]
    expected = [_is_text(value) for value in values]
    path = str(tmp_path / "bad.parquet")
    pq.write_table(pa.table({"name": _strings(values), "i": range(len(values))}), path, use_dictionary=False, write_statistics=["i"])
    with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        table = session.scan_parquet(path)
        for i, valid in enumerate(expected):
            query = table.filter(qe.col("i") == i).select("name")
            if valid:
                assert pa.table(query.collect())["name"].to_pylist() == [values[i].decode()]
            else:
                with pytest.raises(ValueError, match=MESSAGE):
                    query.collect()


def test_random_dictionaries_against_the_decoder_of_python(tmp_path):
    # One check runs across several entries and the lengths between them.
    rng = random.Random(4)
    seen = set()
    with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        for _ in range(300):
            values = [value if _is_text(value) or rng.random() < .3 else b"ok" for value in (_random_text(rng) for _ in range(6))]
            path = str(tmp_path / "bad.parquet")
            pq.write_table(pa.table({"name": _strings(values)}), path, use_dictionary=True, write_statistics=False)
            valid = all(map(_is_text, values))
            seen.add(valid)
            query = session.scan_parquet(path)
            if valid:
                assert pa.table(query.collect())["name"].to_pylist() == [value.decode() for value in values]
            else:
                with pytest.raises(ValueError, match=MESSAGE):
                    query.collect()
    assert seen == {True, False}


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_a_character_split_across_two_values(tmp_path, encoding):
    # Together the bytes of the two values are valid, also with an empty value or a null between them.
    # The check takes 64 strings at a time, so try it inside a block and across the end of one.
    for before in (1, 63):
        for between in ([], [b""], [None], [b"", None]):
            for first, second in ((b"a\xc3", b"\xa9b"), (b"\xe2\x82", b"\xac"), (b"x" * 200 + b"\xf0\x9f", b"\x98\x80")):
                values = [b"a"] * before + [first, *between, second, b"b"]
                table = pa.table({"name": _strings(values), "i": range(len(values)), "near": range(len(values)), "few": [True] * len(values)})
                path = _write(tmp_path / "bad.parquet", table, encoding)
                with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
                    with pytest.raises(ValueError, match=MESSAGE):
                        session.scan_parquet(path).select("name").collect()


@pytest.mark.parametrize("nulls", [False, True], ids=["required", "nulls"])
@pytest.mark.parametrize("encoding", ENCODINGS)
def test_a_filter_or_a_length_alone(tmp_path, encoding, nulls):
    # The answer is right or the query fails, whether or not it needs a check.
    path = _write(tmp_path / "bad.parquet", _table(b"\xff\xfe", nulls=nulls), encoding)
    values = [v for i in range(ROWS) if not (nulls and i % 7 == 0) for v in [_value(i) + b"\xff\xfe" * (i == BAD)]]
    queries = {
        "SELECT count(*) FROM t WHERE name LIKE '%xxx%'": sum(b"xxx" in v for v in values),
        "SELECT count(*) FROM t WHERE name <> 'x'": len(values),
        "SELECT sum(octet_length(name)) FROM t WHERE name LIKE '%xxx%'": sum(len(v) for v in values if b"xxx" in v),
        "SELECT sum(octet_length(name)) FROM t": sum(map(len, values)),
        "SELECT count(*) FROM t WHERE name >= '3'": sum(v >= b"3" for v in values),
    }
    unchecked = {"dictionary": 0, "delta_prefix": 0, "plain": 4, "delta_length": 4}[encoding]
    for _, session in _sessions(path):
        for i, (sql, expected) in enumerate(queries.items()):
            try:
                assert pa.table(session.sql(sql).collect()).column(0).to_pylist() == [expected]
                assert encoding != "dictionary", "its entries are checked before anything reads them"
            except ValueError as error:
                assert re.search(MESSAGE, str(error))
                # A check here would slow down searches in long text.
                assert i >= unchecked, sql


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_binary_values_are_never_checked(tmp_path, encoding):
    values = [bytes([i % 256, 0xff, 0xc3]) * (i % 60) for i in range(ROWS)]
    for type in (pa.binary(), pa.large_binary()):
        table = _table().set_column(0, "name", pa.array(values, type))
        path = _write(tmp_path / "t.parquet", table, encoding)
        for _, session in _sessions(path):
            result = pa.table(session.scan_parquet(path).select("name").collect())["name"]
            assert result.type == type and result.to_pylist() == values


@pytest.mark.parametrize("encoding", ["plain", "delta_length", "delta_prefix"])
def test_text_inside_lists_and_structs(tmp_path, encoding):
    option = {"plain": "PLAIN", "delta_length": "DELTA_LENGTH_BYTE_ARRAY", "delta_prefix": "DELTA_BYTE_ARRAY"}[encoding]
    for value, valid in ((b"b\xff", False), ("bé".encode(), True)):
        text = _strings([b"a", value, None, b"c"])
        for leaf, array in {"name.list.element": pa.ListArray.from_arrays(pa.array([0, 2, 2, 4], pa.int32()), text),
                            "name.text": pa.StructArray.from_arrays([text, pa.array(range(4))], ["text", "n"])}.items():
            path = str(tmp_path / "bad.parquet")
            pq.write_table(pa.table({"name": array}), path, use_dictionary=False, column_encoding={leaf: option}, write_statistics=False)
            with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
                read = session.scan_parquet(path).select("name").collect
                if valid:
                    assert pa.table(read())["name"].to_pylist() == array.to_pylist()
                else:
                    with pytest.raises(ValueError, match=MESSAGE):
                        read()


def test_the_error_names_the_file_among_several(tmp_path):
    for name, damage in (("a", None), ("bad", b"\xff"), ("c", None)):
        _write(tmp_path / f"{name}.parquet", _table(damage), "plain")
    for _, session in _sessions(str(tmp_path / "*.parquet")):
        with pytest.raises(ValueError, match=MESSAGE):
            session.sql("SELECT max(name) FROM t").collect()
