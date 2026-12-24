"""Files that are not in memory are opened a few ahead. Nobody may notice that but by the time it takes."""
import os
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

FILES = 30


def write_files(folder, sizes=None):
    paths = []
    for f in range(FILES):
        # Footers of very different length. The statistics hold the text.
        text = "x" * (sizes[f % len(sizes)] if sizes else 1)
        paths.append(folder / f"part{f:02}.parquet")
        pq.write_table(pa.table({"a": [f, f + 100], "s": [text, text]}), paths[-1])
    return paths


def forget(path):
    # The files were just written, so they are in memory. Linux can drop one once it is on the disk.
    # From the first file on that is not in memory, the next ones are opened ahead.
    if hasattr(os, "posix_fadvise"):
        with open(path, "rb+") as file:
            os.fsync(file.fileno())
            os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def remove(path):
    path.unlink()


def cut(path):
    path.write_bytes(path.read_bytes()[:-20])


def shorten(path):
    path.write_bytes(b"PAR1")


def damage(path):
    data = bytearray(path.read_bytes())
    length = int.from_bytes(data[-8:-4], "little")
    data[-8 - length:-8] = bytes(length)
    path.write_bytes(data)


def other_type(path):
    pq.write_table(pa.table({"a": ["text"], "s": ["x"]}), path)


def register_error(paths):
    forget(paths[0])
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(Exception) as error:
            session.register("t", [str(p) for p in paths])
        return type(error.value), str(error.value)


@pytest.mark.parametrize("second", [remove, cut, shorten, damage])
@pytest.mark.parametrize("first", [remove, cut, shorten])
def test_the_first_bad_file_is_reported(tmp_path, first, second):
    paths = write_files(tmp_path)
    first(paths[12])
    alone = register_error(paths)
    for behind in (13, 15, 29):
        second(paths[behind])
        assert register_error(paths) == alone


@pytest.mark.parametrize("bad", [damage, other_type])
def test_a_file_that_cannot_be_read_comes_before_one_that_does_not_fit(tmp_path, bad):
    # All footers are read before the first one is decoded.
    paths = write_files(tmp_path)
    remove(paths[20])
    missing = register_error(paths)
    bad(paths[3])
    assert register_error(paths) == missing


def test_footers_of_very_different_length(tmp_path):
    paths = write_files(tmp_path, sizes=[1, 40, 3000, 200_000, 7])
    forget(paths[0])
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", [str(p) for p in paths])
        got = pa.table(session.sql("SELECT count(*) AS n, sum(a) AS a, sum(length(s)) AS s FROM t").collect())
    assert got.to_pylist() == [{"n": 2 * FILES, "a": sum(2 * f + 100 for f in range(FILES)),
                                "s": 2 * FILES // 5 * (1 + 40 + 3000 + 200_000 + 7)}]


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no such limit")
@pytest.mark.parametrize("free", [1, 3])
def test_one_free_file_handle_is_enough(tmp_path, free):
    forget(write_files(tmp_path)[0])
    script = f"""
import glob, os, resource
import quixote as qe
with qe.Runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
    paths = sorted(glob.glob({str(tmp_path / '*.parquet')!r}))
    resource.setrlimit(resource.RLIMIT_NOFILE, (100, resource.getrlimit(resource.RLIMIT_NOFILE)[1]))
    held = []
    try:
        while True:
            held.append(os.open(os.devnull, os.O_RDONLY))
    except OSError:
        pass
    for handle in held[:{free}]:
        os.close(handle)
    session.register("t", paths)
    for handle in held[{free}:]:
        os.close(handle)
    print(session.sql("SELECT count(*) AS n FROM t").collect().num_rows, len(paths))
"""
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert (done.stdout.split(), done.returncode) == (["1", str(FILES)], 0), done.stderr
