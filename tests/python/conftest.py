"""The CMake development build owns test-only native fixtures."""
import os
import sys
from pathlib import Path

import pytest

# nanobind reports leaked objects at exit only in tests. The child programs inherit this.
os.environ["QUIXOTE_TEST_LEAK_WARNINGS"] = "1"
sys.path.insert(0, os.environ.get("QUIXOTE_TEST_EXTENSION_DIR", str(Path(__file__).resolve().parents[2] / "build" / "dev")))


@pytest.hookimpl(wrapper=True)
def pytest_runtest_call(item):
    """Leaves out a test that needs Parquet if the package was built without it, which is an option. Whoever tests a package
    that has to have Parquet sets QUIXOTE_TEST_PARQUET, and then the test fails."""
    try:
        return (yield)
    except Exception as error:
        missing = ("built without Parquet support", "Parquet SQL support is not enabled")
        if not os.environ.get("QUIXOTE_TEST_PARQUET") and any(text in str(error) for text in missing):
            pytest.skip("requires Parquet")
        raise
