"""The wheel includes nanobind, so it has to carry the license of the version that it is built with."""
from importlib import metadata
from pathlib import Path


def test_the_license_of_nanobind_is_that_of_the_installed_version():
    root = Path(__file__).resolve().parents[2]
    installed, = [file for file in metadata.files("nanobind") or [] if file.match("*.dist-info/licenses/LICENSE")]
    assert (root / "third_party/licenses/nanobind.txt").read_bytes() == installed.locate().read_bytes()
