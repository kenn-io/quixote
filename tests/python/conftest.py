"""The CMake development build owns test-only native fixtures."""
import os
import sys
from pathlib import Path

# nanobind reports leaked objects at exit only in tests. The child programs inherit this.
os.environ["QUIXOTE_TEST_LEAK_WARNINGS"] = "1"
sys.path.insert(0, os.environ.get("QUIXOTE_TEST_EXTENSION_DIR", str(Path(__file__).resolve().parents[2] / "build" / "dev")))
