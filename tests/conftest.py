"""A run in several processes (pytest -n) fails if one of them ends badly after its last test. pytest-xdist does not look at that."""
import pytest

processes = {}


@pytest.hookimpl(optionalhook=True)
def pytest_testnodeready(node):
    processes[node.gateway.id] = node.gateway._io.popen


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_sessionfinish():
    yield
    if bad := {name: process.returncode for name, process in processes.items() if process.returncode}:
        pytest.exit(f"processes of this run ended with an error: {bad}", returncode=pytest.ExitCode.INTERNAL_ERROR)
