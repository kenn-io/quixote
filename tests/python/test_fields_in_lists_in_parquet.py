"""A query over Parquet that needs one field of the structs in a list reads that field and nothing else of them. The answers are in
tests/sql/lists/fields_of_elements.test, and here are those that need rows enough for several pages."""
import os
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

pytestmark = pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")

ROWS = 5000
TAG = pa.struct([("name", pa.string()), ("n", pa.int64()), ("note", pa.string()), ("by", pa.struct([("who", pa.string()), ("at", pa.list_(pa.int64()))]))])


def tags(i):
    if i % 13 == 0:
        return None
    note = f"{i * 2654435761 % 2**32:x} nobody asks for this" * 4
    by = None if i % 7 == 0 else {"who": f"w{i % 90}", "at": [i, None][: i % 3]}
    return [{"name": f"tag {i % 50}", "n": None if i % 5 == 0 else i % 20, "note": note, "by": by}, None, {"name": None, "n": i, "note": note, "by": None}][: i % 4]


@pytest.fixture(scope="module")
def posts():
    return pa.table({"id": range(ROWS), "tags": pa.array([tags(i) for i in range(ROWS)], pa.list_(TAG))})


@pytest.fixture(scope="module")
def path(posts, tmp_path_factory):
    path = tmp_path_factory.mktemp("posts") / "posts.parquet"
    pq.write_table(posts, path, row_group_size=1000, compression="none", use_dictionary=False, data_page_size=1000)
    return path


@pytest.fixture
def session(posts):
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as opened:
        opened.register("posts", posts)
        yield opened


def ask(session, sql):
    result = session.sql(sql).collect(profile=True)
    return pa.table(result), sum(op["io_bytes"] for op in result.profile.operators if op["name"] == "ParquetScan")


def stored(path, *names):
    """The bytes of these columns in the file. The parts of a path are those of the struct, without the names of the list."""
    footer = pq.ParquetFile(path).metadata
    chunks = [footer.row_group(g).column(c) for g in range(footer.num_row_groups) for c in range(footer.num_columns)]
    inside = tuple(name + "." for name in names)
    return sum(c.total_compressed_size for c in chunks if (c.path_in_schema.replace(".list.element", "") + ".").startswith(inside))


# What each query needs, and how often it reads the file.
READS = {
    "SELECT id, tags[1].name AS a FROM posts": (["id", "tags.name"], 1),
    "SELECT id, tags[-1].by.who AS a, tags[2].n AS b FROM posts": (["id", "tags.by.who", "tags.n"], 1),
    "SELECT [t.name FOR t IN tags] AS a FROM posts": (["tags.name"], 1),
    "SELECT [t.name FOR t IN tags IF t.n > 5] AS a FROM posts": (["tags.name", "tags.n"], 1),
    "SELECT [[x + t.n FOR x IN t.by.at] FOR t IN tags] AS a FROM posts": (["tags.n", "tags.by.at"], 1),
    "SELECT id, i, t.n AS a FROM posts, unnest(tags) WITH ORDINALITY AS u(t, i)": (["id", "tags.n"], 1),
    "SELECT len(tags) AS a, [t IS NULL FOR t IN tags] AS b FROM posts": (["tags.n"], 1),
    "SELECT id, list_count(tags) AS a FROM posts": (["id", "tags.n"], 1),
    "SELECT tags[1].name AS a, count(*) AS n FROM posts WHERE tags[1].n < 9 GROUP BY 1": (["tags.name", "tags.n"], 1),
    "SELECT id, tags[1].name AS a FROM (SELECT * FROM posts UNION ALL SELECT * FROM posts WHERE tags[1].n = 3) v": (["id", "tags.name", "tags.n"], 2),
    "SELECT a.id, b.tags[1].name AS a FROM posts a JOIN posts b ON a.id = b.id + 1 AND len(a.tags) > 0": (["id", "tags.name", "tags.n"], 2),
    "SELECT id, tags[1].name AS a, lag(tags[1].n) OVER (ORDER BY id) AS b FROM (SELECT * FROM posts ORDER BY id LIMIT 3000) v": (["id", "tags.name", "tags.n"], 1),
    "WITH p AS (SELECT * FROM posts WHERE id % 3 = 0) SELECT a.id, a.tags[1].n AS a, b.tags[2].n AS b FROM p a JOIN p b ON a.id = b.id": (["id", "tags.n"], 2),
    # The rounds of a recursion read whole structs of the rows that they share with others. The other rows are read as before.
    "WITH RECURSIVE p AS (SELECT * FROM posts LIMIT 9000), q AS (SELECT * FROM posts LIMIT 8000), r AS (SELECT id FROM p WHERE id = 1 UNION ALL SELECT p.id FROM r JOIN p ON p.id = r.id * 2 AND len(p.tags) >= 0) "
    "SELECT count(*) AS n, (SELECT max(tags[1].name) FROM p) AS a, (SELECT max(tags[1].name) FROM q) AS b FROM r": (["id", "tags"], 1.05),
    # All of a list is read once, whatever else somebody needs of it.
    "SELECT id, tags, tags[1].name AS a, len(tags) AS n FROM posts WHERE tags[1].n = 3": (["id", "tags"], 1),
}


@pytest.mark.parametrize("sql", READS)
def test_only_the_needed_fields_are_read(session, path, sql):
    wanted, _ = ask(session, sql)
    got, read = ask(session, sql.replace("FROM posts", f"FROM '{path}'").replace("JOIN posts", f"JOIN '{path}'"))
    assert got.schema.types == wanted.schema.types
    assert sorted(map(repr, got.to_pylist())) == sorted(map(repr, wanted.to_pylist())) != []
    columns, times = READS[sql]
    assert read < times * stored(path, *columns) * 1.2
    assert columns[-1] == "tags" or stored(path, *columns) < stored(path, "tags") / 3
