import adbc_drivers_validation.tests.connection as base

from . import quixote


def pytest_generate_tests(metafunc) -> None:
    return base.generate_tests([quixote.get_quirks()], metafunc)


class TestConnection(base.TestConnection):
    pass
