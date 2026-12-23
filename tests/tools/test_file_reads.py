"""Counting footer reads in a system call trace."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import file_reads  # noqa: E402
from benchmarks.tpch import suite  # noqa: E402

# /d/a.parquet has 1,000 bytes and a footer that starts at 900.
TRACE = r"""
10  openat(AT_FDCWD, "/d/a.parquet", O_RDONLY) = 3
10  pread64(3, "PAR1"..., 108, 892)     = 108
10  stat("/benchmark-timed-run/Q01", 0x7ff) = -1 ENOENT (No such file or directory)
10  openat(AT_FDCWD, "/d/a.parquet", O_RDONLY <unfinished ...>
11  read(9, "other file", 10)           = 10
10  <... openat resumed>)               = 4
11  pread64(4, "tail"..., 50, 950)      = 50
11  pread64(4, "x, 900) = 100"..., 100, 900 <unfinished ...>
10  openat(AT_FDCWD, "/d/b.parquet", O_RDONLY) = 5
11  <... pread64 resumed>)              = 100
11  preadv2(4, [{iov_base="d"..., iov_len=64}], 1, 0, RWF_NOWAIT) = 64
10  stat("/benchmark-timed-run/end", 0x7ff) = -1 ENOENT (No such file or directory)
10  pread64(4, "warm-up of the next"..., 100, 900) = 100
10  stat("/benchmark-timed-run/Q02", 0x7ff) = -1 ENOENT (No such file or directory)
10  lseek(4, 896, SEEK_SET)             = 896
10  read(4, "footer"..., 60)            = 60
10  read(4, "footer"..., 44)            = 44
10  preadv2(4, [{iov_base="f"..., iov_len=100}], 1, 900, 0) = 100
10  close(4)                            = 0
10  openat(AT_FDCWD, "/d/notes.txt", O_RDONLY) = 4
10  pread64(4, "x"..., 100, 900)        = 100
"""


def test_counts_whole_footers_of_the_timed_run_only():
    counts = file_reads.count(TRACE.strip().splitlines(), {"/d/a.parquet": 900})
    assert counts == {
        # Not the read of the last 50 bytes, and nothing from outside the timed runs.
        "Q01": {"a.parquet": {"opens": 1, "footers": 1}},
        "Q02": {"a.parquet": {"opens": 0, "footers": 2}},
    }
    assert file_reads.summarize(counts) == {
        "most_footers": {"count": 2, "query": "Q02", "file": "a.parquet"},
        "most_opens": {"count": 1, "query": "Q01", "file": "a.parquet"},
    }


def test_a_repeated_query_counts_its_last_run():
    lines = TRACE.strip().splitlines()
    first = lines[2:lines.index('10  stat("/benchmark-timed-run/end", 0x7ff) = -1 ENOENT (No such file or directory)') + 1]
    trace = [*first, first[0], '10  openat(AT_FDCWD, "/d/a.parquet", O_RDONLY) = 4']
    assert file_reads.count(first, {"/d/a.parquet": 900}) == {"Q01": {"a.parquet": {"opens": 1, "footers": 1}}}
    assert file_reads.count(trace, {"/d/a.parquet": 900}) == {"Q01": {"a.parquet": {"opens": 1, "footers": 0}}}


READER = """
import os, sys
from benchmarks import file_reads
def footer():
    file = os.open(sys.argv[1], os.O_RDONLY)
    os.pread(file, 38, 24)
    os.close(file)
footer()
with file_reads.marks("Q01"):
    footer(), footer()
try:
    with file_reads.marks("Q02"):
        raise RuntimeError
except RuntimeError:
    footer()
"""


@pytest.mark.skipif(not shutil.which("strace"), reason="needs strace")
def test_a_real_trace_shows_what_a_timed_run_reads(tmp_path: Path):
    path, trace = tmp_path / "x.parquet", tmp_path / "trace"
    path.write_bytes(b"PAR1" + b"d" * 20 + b"f" * 30 + (30).to_bytes(4, "little") + b"PAR1")
    done = subprocess.run([*file_reads.STRACE, "-o", str(trace), sys.executable, "-c", READER, str(path)], cwd=REPO_ROOT,
                          env={**os.environ, "BENCHMARK_COUNT_READS": "1", "PYTHONPATH": str(REPO_ROOT)}, capture_output=True, text=True)
    if "Operation not permitted" in done.stderr:
        pytest.skip("strace may not trace here")
    assert done.returncode == 0, done.stderr
    counts = file_reads.count(trace.read_text().splitlines(), file_reads.footer_starts([path]))
    assert counts == {"Q01": {"x.parquet": {"opens": 2, "footers": 2}}, "Q02": {}}


def test_a_trace_without_the_expected_marks_is_an_error(tmp_path: Path, monkeypatch):
    def run(cmd: list[str], env: dict, timeout: float | None, pass_fds: tuple = ()) -> bool:
        assert env["BENCHMARK_COUNT_READS"] == "1"
        seen.append(cmd[cmd.index("--engine") + 1])
        (suite.REPO_ROOT / cmd[cmd.index("-o") + 1]).write_text(TRACE)
        (suite.REPO_ROOT / cmd[cmd.index("--out") + 1]).write_text(json.dumps({"queries": [{"query": q} for q in queries]}))
        return True

    seen: list[str] = []
    monkeypatch.setattr(suite, "run_engine", run)
    (tmp_path / "tables").mkdir()
    args = argparse.Namespace(condition="warm-session", out_dir=tmp_path, data_dir=tmp_path, numa_node=0, lock=None, max_background_cpus=None, settle_timeout=1.0)
    command = lambda engine, _args, _threads, out: (["run", "--engine", engine, "--out", str(out)], {})
    manifest: dict = {}
    queries = ["Q01", "Q02"]
    for threads in (4, 8, 64):
        (tmp_path / f"duckdb-{threads}t-warm-session.json").write_text(f"result at {threads} threads")
    # Polars and chDB map files into memory, so a trace of reads would show zero. DataFusion ran into the
    # time limit and has no result, so nothing bounds how long it would run here.
    for threads in (8, 8, 64):
        suite.count_reads(["duckdb", "polars", "chdb", "datafusion"], threads, args, [], manifest, lambda: None, command)
        assert manifest["file_reads"]["duckdb"]["threads"] == threads and set(manifest["file_reads"]) == {"duckdb"}
    assert seen == ["duckdb", "duckdb"]
    # A new measurement may have other settings, so its reads are counted again.
    (tmp_path / "duckdb-64t-warm-session.json").write_text("another result at 64 threads")
    suite.count_reads(["duckdb"], 64, args, [], manifest, lambda: None, command)
    assert seen == ["duckdb"] * 3
    queries.append("Q03")
    with pytest.raises(RuntimeError, match="does not show the start of every timed query"):
        suite.count_reads(["duckdb"], 4, args, [], manifest, lambda: None, command)


def test_finds_where_a_footer_starts(tmp_path: Path):
    path = tmp_path / "x.parquet"
    path.write_bytes(b"PAR1" + b"d" * 20 + b"f" * 30 + (30).to_bytes(4, "little") + b"PAR1")
    assert file_reads.footer_starts([path]) == {str(path.resolve()): 24}
