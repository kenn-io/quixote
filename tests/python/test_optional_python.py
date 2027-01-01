"""The module refers to Python only weakly, so that a program without Python can load it: python/bindings/optional_python.h.
A function that this version of Python does not have would then not stop the import, but crash where something calls it."""
import ctypes
import subprocess
import sys

import pytest

import quixote._native


@pytest.mark.skipif(sys.platform == "win32", reason="Windows does not import a module with an unknown function")
def test_this_python_has_every_name_that_the_module_uses():
    command = ["nm", "-u"] if sys.platform == "darwin" else ["nm", "-D", "-u"]
    lines = subprocess.run([*command, quixote._native.__file__], check=True, capture_output=True, text=True).stdout.splitlines()
    names = [line.split()[-1].split("@")[0] for line in lines if line.strip()]
    if sys.platform == "darwin":
        names = [name.removeprefix("_") for name in names]
    names = [name for name in names if name.startswith(("Py", "_Py"))]
    assert "PyErr_SetString" in names
    assert [name for name in names if not hasattr(ctypes.pythonapi, name)] == []
