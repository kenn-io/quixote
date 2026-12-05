import os
import sys
import typing
from pathlib import Path

import adbc_driver_manager
import adbc_driver_manager.dbapi
import adbc_drivers_validation.model
import adbc_drivers_validation.tests.conftest
import pytest
from adbc_drivers_validation.tests.conftest import (  # noqa: F401
    conn,
    db_kwargs,
    manual_test,
    pytest_collection_modifyitems,
)

from . import quixote

pytest_addoption = adbc_drivers_validation.tests.conftest.pytest_addoption


@pytest.fixture(scope="session")
def driver(request) -> adbc_drivers_validation.model.DriverQuirks:
    assert request.param.startswith("quixote")
    return quixote.get_quirks()


@pytest.fixture(scope="session")
def driver_path() -> str:
    """QUIXOTE_ADBC_DRIVER, or the driver from the dev build."""
    if path := os.environ.get("QUIXOTE_ADBC_DRIVER"):
        return path
    if sys.platform == "win32":
        name = "quixote_adbc.dll"
    else:
        name = "libquixote_adbc.dylib" if sys.platform == "darwin" else "libquixote_adbc.so"
    return str(Path(__file__).parents[2] / "build" / "dev" / name)


@pytest.fixture(scope="session")
def conn_factory(
    driver_path: str,
    db_kwargs: dict[str, typing.Any],  # noqa: F811
) -> typing.Callable[[], adbc_driver_manager.dbapi.Connection]:
    # One database shared by every connection, as one Quixote database's catalog is.
    kwargs = db_kwargs.copy()
    kwargs["driver"] = driver_path
    kwargs["entrypoint"] = "AdbcDriverInit"
    db = adbc_driver_manager.AdbcDatabase(**kwargs)
    shared_db = adbc_driver_manager.dbapi._SharedDatabase(db)

    def _factory() -> adbc_driver_manager.dbapi.Connection:
        return adbc_driver_manager.dbapi.Connection(shared_db, adbc_driver_manager.AdbcConnection(db), autocommit=True)

    return _factory
