"""The history of the code keeps every version of a file for good, and everybody who clones it gets all of them."""
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
MOST_BYTES = 200_000
CODE = {".cc", ".h"}  # People write it, so it grows slowly, and small changes of it take little room.
LARGE = {
    "src/time_zones.inc": "All rules of all time zones. The library cannot count on the files of the system, which Windows does not have.",
    "tests/fixtures/parquet/java-tiny-dictionary.parquet": "Written by Java, which the tests do not have. Nobody changes it.",
    "tests/fixtures/parquet/java-tiny-plain.parquet": "Written by Java, which the tests do not have. Nobody changes it.",
    "uv.lock": "The exact Python packages of all builds and tests. uv writes it, and needs all of it.",
}


def test_large_files_have_a_reason_to_be_here():
    """Results of benchmarks go to the branch benchmark-data. For another large file, add the reason above."""
    paths = subprocess.run(["git", "ls-files", "-z", "--", ".", ":!third_party"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split("\0")[:-1]
    large = {path: size for path in paths if Path(path).suffix not in CODE and (ROOT / path).is_file() and (size := (ROOT / path).stat().st_size) > MOST_BYTES}
    assert not {path: size for path, size in large.items() if path not in LARGE}
