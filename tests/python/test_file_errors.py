"""An error about a file is the one that Python's own `open` raises: its class, number, text and file name."""
import errno
import os
import sys

import pytest

import quixote as qe
from runtime_factory import make_runtime

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")
WINDOWS = sys.platform == "win32"
# Root may read and write everything, and Windows has no such permissions. Then there is no error to look at.
ALL_ALLOWED = WINDOWS or os.geteuid() == 0


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session


@pytest.fixture
def folder(tmp_path):
    pq.write_table(pa.table({"a": [1, 2]}), tmp_path / "ok.parquet")
    (tmp_path / "folder").mkdir()
    return tmp_path


def error_of(action):
    with pytest.raises(OSError) as caught:
        action()
    return caught.value


def assert_same_error(error, expected):
    assert (type(error), error.errno, error.filename) == (type(expected), expected.errno, expected.filename)
    # Windows has two texts for some numbers, one of the C library and one of the system.
    if not WINDOWS:
        assert str(error) == str(expected)


def check_reading(session, path):
    path = str(path)
    expected = error_of(lambda: open(path, "rb"))
    for read in (lambda: session.scan_parquet(path), lambda: session.sql(f"SELECT * FROM '{path}'"),
                 lambda: session.sql(f"SELECT * FROM read_parquet('{path}')"), lambda: session.register("t", path)):
        assert_same_error(error_of(read), expected)


@pytest.mark.parametrize("name", ["missing.parquet", "missing/x.parquet", "ünï.parquet", "ok.parquet/x"])
def test_reading_names_the_missing_file(session, folder, name):
    check_reading(session, folder / name)


def test_reading_names_the_one_of_several_files(session, folder):
    paths = [folder / "ok.parquet", folder / "missing.parquet", folder / "ok.parquet"]
    assert_same_error(error_of(lambda: session.scan_parquet(paths)), error_of(lambda: open(str(paths[1]), "rb")))


def test_the_name_is_the_one_that_was_passed(session, folder, monkeypatch):
    monkeypatch.chdir(folder)
    for paths in ("missing.parquet", ["ok.parquet", "missing.parquet"]):
        error = error_of(lambda: session.scan_parquet(paths))
        assert isinstance(error, FileNotFoundError) and error.filename == "missing.parquet"


def test_reading_names_the_forbidden_file(session, folder):
    if ALL_ALLOWED:
        return
    path = folder / "ok.parquet"
    path.chmod(0)
    check_reading(session, path)


@pytest.mark.skipif(sys.platform == "win32", reason="needs symbolic links")
def test_reading_names_a_link_that_leads_nowhere(session, folder):
    (folder / "broken.parquet").symlink_to("nowhere")
    (folder / "circle.parquet").symlink_to("circle.parquet")
    check_reading(session, folder / "broken.parquet")
    check_reading(session, folder / "circle.parquet")


@pytest.mark.skipif(sys.platform == "win32", reason="Windows does not delete an open file")
def test_a_file_deleted_after_planning_is_named(session, folder):
    path = str(folder / "ok.parquet")
    query = session.scan_parquet(path)
    os.unlink(path)
    assert_same_error(error_of(query.collect), error_of(lambda: open(path, "rb")))


def test_a_file_changed_after_planning_is_named(session, folder):
    path = folder / "ok.parquet"
    query = session.scan_parquet(path)
    pq.write_table(pa.table({"a": list(range(1000))}), folder / "other.parquet")
    path.write_bytes((folder / "other.parquet").read_bytes())
    error = error_of(query.collect)
    assert (error.errno, error.filename) == (errno.EIO, str(path)) and "changed since planning" in str(error)


def no_magic(data):
    return data[:-4] + b"none"


def damaged_footer(data):
    length = int.from_bytes(data[-8:-4], "little")
    return data[:-8 - length] + bytes(length) + data[-8:]


@pytest.mark.parametrize("damage, text", [
    (no_magic, "invalid Parquet magic"), (lambda data: data[:8], "too short"), (lambda data: b"", "too short"),
    (lambda data: data[:-4] + b"PARE", "encrypted"), (lambda data: data[:-8] + b"\xff" * 4 + b"PAR1", "footer length"), (damaged_footer, "metadata"),
])  # fmt: skip
def test_a_file_that_is_not_parquet_is_named(session, folder, damage, text):
    path = folder / "damaged.parquet"
    path.write_bytes(damage((folder / "ok.parquet").read_bytes()))
    good = folder / "ok.parquet"
    for read in (lambda: session.scan_parquet(path), lambda: session.scan_parquet([good, path, good]), lambda: session.sql(f"SELECT * FROM '{path}'")):
        with pytest.raises((ValueError, NotImplementedError), match=text) as error:
            read()
        assert str(error.value).endswith(f"(Parquet file '{path}')")


@pytest.mark.parametrize("name, kind", [("zones.csv", "a CSV file"), ("zones.TSV.gz", "a TSV file"), ("short.json", "a JSON file"), ("sales.vortex", "a Vortex file")])
def test_a_file_of_another_kind_is_named(session, folder, name, kind):
    path = folder / name
    path.write_bytes(b"id\n" if name.startswith("short") else b"id,zone\n1,Newark Airport\n2,Jamaica Bay\n")
    for read in (lambda: session.sql(f"SELECT * FROM '{path}'"), lambda: session.sql(f"SELECT * FROM read_parquet('{path}')")):
        with pytest.raises(ValueError) as error:
            read()
        assert str(error.value).startswith(f"'{path}' is not a Parquet file, but {kind} by its name. Read it with ")


def test_a_parquet_file_can_have_any_name(session, folder):
    path = folder / "result.csv"
    with pytest.raises(NotImplementedError, match="the name of a CSV file"):
        session.execute(f"COPY (SELECT 1 AS a) TO '{path}'")
    assert not path.exists()
    session.execute(f"COPY (SELECT 1 AS a) TO '{path}' (FORMAT PARQUET)")
    for other in ("result", "result.pq", "result.2026.12", "csv"):
        session.execute(f"COPY (SELECT 1 AS a) TO '{folder / other}'")
        assert pq.read_table(folder / other)["a"].to_pylist() == [1]
    # The name says nothing about a file that is Parquet.
    assert pa.table(session.sql(f"SELECT * FROM '{path}'").collect())["a"].to_pylist() == [1]
    session.sql("SELECT 2 AS a").write_parquet(folder / "own.csv")
    assert pq.read_table(folder / "own.csv")["a"].to_pylist() == [2]


def test_a_file_with_another_type_is_named(session, folder):
    pq.write_table(pa.table({"a": ["text"]}), folder / "other.parquet")
    with pytest.raises(ValueError, match="cannot read the column 'a' of these Parquet files together: it is int64 in .* and utf8 in ") as error:
        session.scan_parquet([folder / "ok.parquet", folder / "other.parquet"])
    assert str(folder / "other.parquet") in str(error.value)


@pytest.mark.parametrize("name, text", [("no*.parquet", "no files matched"), ("missing/*.parquet", "no files matched"),
                                        ("folder", "contains no .parquet files")])
def test_a_pattern_or_folder_without_files_is_a_missing_file(session, folder, name, text):
    path = str(folder / name)
    for read in (lambda: session.scan_parquet(path), lambda: session.sql(f"SELECT * FROM '{path}'")):
        error = error_of(read)
        assert isinstance(error, FileNotFoundError) and error.filename == path and text in str(error)


def test_a_folder_that_cannot_be_listed_is_named(session, folder):
    if ALL_ALLOWED:
        return
    (folder / "folder").chmod(0)
    try:
        expected = error_of(lambda: os.listdir(str(folder / "folder")))
        for path in (folder / "folder", folder / "**" / "*.parquet"):
            assert_same_error(error_of(lambda: session.scan_parquet(path)), expected)
    finally:
        (folder / "folder").chmod(0o755)


def writers(session, path, overwrite, rows="SELECT 1 AS a"):
    query = session.sql(rows)
    copy = f"COPY ({rows}) TO '{path}' (FORMAT PARQUET, OVERWRITE {overwrite})"
    return lambda: query.sink_parquet(path, overwrite=overwrite), lambda: session.execute(copy)


@pytest.mark.parametrize("name", ["missing/x.parquet", "folder", "ok.parquet/x"])
@pytest.mark.parametrize("overwrite", [True, False])
def test_writing_names_the_file(session, folder, name, overwrite):
    path = str(folder / name)
    expected = error_of(lambda: open(path, "wb" if overwrite else "xb"))
    if WINDOWS and name == "folder" and not overwrite:
        expected = FileExistsError(errno.EEXIST, "", path)  # Python says there that it has no permission.
    for write in writers(session, path, overwrite):
        assert_same_error(error_of(write), expected)


def test_writing_names_the_file_that_exists(session, folder):
    path = str(folder / "ok.parquet")
    before = (folder / "ok.parquet").read_bytes()
    for write in writers(session, path, False):
        assert_same_error(error_of(write), error_of(lambda: open(path, "xb")))
    assert (folder / "ok.parquet").read_bytes() == before
    assert sorted(os.listdir(folder)) == ["folder", "ok.parquet"]


def test_writing_names_the_file_in_a_forbidden_folder(session, folder):
    if ALL_ALLOWED:
        return
    path = str(folder / "folder" / "x.parquet")
    (folder / "folder").chmod(0o500)
    try:
        for write in writers(session, path, True):
            assert_same_error(error_of(write), error_of(lambda: open(path, "wb")))
    finally:
        (folder / "folder").chmod(0o755)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no limit for the size of a file")
def test_a_write_that_fails_halfway_names_the_file(session, folder):
    import resource

    path = str(folder / "x.parquet")
    old = resource.getrlimit(resource.RLIMIT_FSIZE)
    for write in writers(session, path, True, "SELECT range * range * 7919 % 1000003 AS a FROM range(100000)"):
        resource.setrlimit(resource.RLIMIT_FSIZE, (10_000, old[1]))
        try:
            error = error_of(write)
        finally:
            resource.setrlimit(resource.RLIMIT_FSIZE, old)
        assert (error.errno, error.filename) == (errno.EFBIG, path)
    assert sorted(os.listdir(folder)) == ["folder", "ok.parquet"]


def test_a_statement_that_fills_a_table_names_the_file(session, folder):
    path = str(folder / "ok.parquet")
    session.execute("CREATE TABLE t (a BIGINT)")
    os.unlink(path)
    for statement in (f"INSERT INTO t SELECT a FROM '{path}'", f"CREATE TABLE u AS SELECT * FROM '{path}'",
                      f"WITH RECURSIVE r(a, b) AS (SELECT 1, NULL UNION ALL SELECT r.a + 1, NULL FROM r JOIN '{path}' f ON f.a = r.a)"
                      " SELECT * FROM r"):
        error = error_of(lambda: session.execute(statement))
        assert isinstance(error, FileNotFoundError) and error.filename == path


def test_a_spill_directory_is_named(folder):
    if ALL_ALLOWED:
        return
    (folder / "folder").chmod(0o500)
    try:
        error = error_of(lambda: qe.Runtime(spill_directory=folder / "folder"))
        assert isinstance(error, PermissionError) and error.filename == str(folder / "folder")
        error = error_of(lambda: qe.Runtime(spill_directory=folder / "folder" / "below"))
        assert isinstance(error, PermissionError) and error.filename == str(folder / "folder" / "below")
    finally:
        (folder / "folder").chmod(0o755)
    error = error_of(lambda: qe.Runtime(spill_directory=folder / "ok.parquet"))
    assert error.filename == str(folder / "ok.parquet")
