import adbc_drivers_validation.tests.query as base

from . import quixote


def pytest_generate_tests(metafunc) -> None:
    return base.generate_tests([quixote.get_quirks()], metafunc)


class TestQuery(base.TestQuery):
    pass
