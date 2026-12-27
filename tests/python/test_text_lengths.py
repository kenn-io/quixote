"""Characters and bytes of texts over blocks of rows, checked against the texts in Python."""
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

N = 1300  # Five blocks and a part of one.
RANDOM = random.Random(3)
SIZES = [*range(18), 23, 24, 31, 32, 33, 40, 63, 64, 65, 130]  # Around the words and vectors that the bytes go into.
OTHERS = "äßé€漢😀\u0301"  # Two to four bytes each.


def text(k, share):
    letters = ["abc XYZ~\x7f"[RANDOM.randrange(9)] for _ in range(SIZES[k % len(SIZES)])]
    if letters and RANDOM.random() < share:
        letters[RANDOM.choice([0, -1, len(letters) // 2])] = RANDOM.choice(OTHERS)
    return "".join(letters)


def column(share, null=0, kind=pa.utf8()):
    return pa.array([None if null and k % null == 2 else text(k, share) for k in range(N)], kind)


T = pa.table({"k": range(N), "ascii": column(0), "nulls": column(0, 5), "few": column(0.002), "many": column(0.7, 7), "large": column(0.05, 6, pa.large_utf8())})


@pytest.fixture(scope="module", params=["table"] + (["parquet"] if os.environ.get("QUIXOTE_TEST_PARQUET") else []))
def session(request, tmp_path_factory):
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        if request.param == "parquet":
            path = tmp_path_factory.mktemp("lengths") / "t.parquet"
            pq.write_table(T, path, row_group_size=500)
            session.register("t", str(path))
        else:
            # Slices, so that the first text does not start at the first byte.
            session.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=301)))
        yield session


def check(session, name, expression, expected):
    """Compares all rows, and those that a filter leaves: close to each other, and far apart."""
    values = T[name].to_pylist()
    for condition, rows in (("true", range(N)), ("k % 3 > 0", [k for k in range(N) if k % 3]), ("k % 50 = 7", range(7, N, 50))):
        got = pa.table(session.sql(f"SELECT k, {expression} AS x FROM t WHERE {condition}").collect()).sort_by("k")["x"].to_pylist()
        assert got == [None if values[k] is None else expected(values[k]) for k in rows], (name, condition)


def test_characters_and_bytes(session, subtests):
    for name in T.column_names[1:]:
        with subtests.test(name=str(name)):
            check(session, name, f"length({name})", len)
            check(session, name, f"octet_length({name})", lambda x: len(x.encode()))
            # Texts that the statement makes have no offsets.
            check(session, name, f"length({name} || 'ä€')", lambda x: len(x) + 2)
            check(session, name, f"octet_length({name} || 'ä€')", lambda x: len(x.encode()) + 5)
            check(session, name, f"length(substr({name}, 2))", lambda x: max(len(x) - 1, 0))


def test_long_texts_between_the_rows_of_a_filter():
    """Neither the length of the texts that a filter drops nor their characters matter to the others."""
    texts = [["a" * (k % 5), "long " * 60, "ß" + "x" * (k % 9), "é" * 40][k % 4] for k in range(600)]
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"k": range(600), "s": texts}))
        for rest in ("0", "1", "2", "0, 1", "0, 2", "1, 3"):
            got = pa.table(session.sql(f"SELECT k, length(s) AS n FROM t WHERE k % 4 IN ({rest}) ORDER BY k").collect())["n"].to_pylist()
            assert got == [len(text) for k, text in enumerate(texts) if str(k % 4) in rest.split(", ")]


def test_texts_under_a_null_do_not_count(subtests):
    for share in [0, 2, 7, 1]:
        for hidden in ["x" * 500, "é" * 300, ""]:
            with subtests.test(share=str(share), hidden=str(hidden)):
                texts = [hidden if not share or k % share == 0 else "aé"[: k % 3] for k in range(600)]
                nulls = pa.array([bool(share) and k % share > 0 for k in range(600)]).buffers()[1]
                column = pa.StringArray.from_buffers(600, *pa.array(texts, pa.utf8()).buffers()[1:], nulls)
                with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
                    session.register("t", pa.table({"k": range(600), "s": column}))
                    for condition, rows in (("true", range(600)), ("k % 3 > 0", [k for k in range(600) if k % 3])):
                        got = pa.table(session.sql(f"SELECT k, length(s) AS n, octet_length(s) AS b FROM t WHERE {condition} ORDER BY k").collect())
                        assert got["n"].to_pylist() == [len(texts[k]) if share and k % share else None for k in rows]
                        assert got["b"].to_pylist() == [len(texts[k].encode()) if share and k % share else None for k in rows]


def test_lengths_in_other_places(session):
    def rows(sql):
        return [tuple(row.values()) for row in pa.table(session.sql(sql).collect()).to_pylist()]

    texts = [x for x in T["many"].to_pylist() if x is not None]
    assert rows("SELECT sum(length(many)), sum(octet_length(many)), max(length(many)), count(length(many)) FROM t") == [
        (sum(map(len, texts)), sum(len(x.encode()) for x in texts), max(map(len, texts)), len(texts))]
    assert rows("SELECT count(*) FROM t WHERE length(many) < octet_length(many)") == [(sum(not x.isascii() for x in texts),)]
    assert rows("SELECT DISTINCT length('straße'), octet_length('straße'), length(CAST(NULL AS VARCHAR)) FROM t") == [(6, 7, None)]
