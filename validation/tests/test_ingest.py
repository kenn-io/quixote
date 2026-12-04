import adbc_drivers_validation.tests.ingest as base

from . import quixote


def pytest_generate_tests(metafunc) -> None:
    return base.generate_tests([quixote.get_quirks()], metafunc)


class TestIngest(base.TestIngest):
    pass
