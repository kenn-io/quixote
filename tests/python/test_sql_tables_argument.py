# SPDX-License-Identifier: MIT
"""The argument tables= of sql() and execute()."""

import collections
import types

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({"x": [1, 2, 3]})


class Lazy(collections.abc.Mapping):
    """A mapping that makes each table when it is asked for."""

    def __getitem__(self, name):
        if name not in ("t", "u"):
            raise KeyError(name)
        return T if name == "t" else T.slice(1)

    def __iter__(self):
        return iter(("t", "u"))

    def __len__(self):
        return 2


@pytest.fixture
def session():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        yield session


@pytest.mark.parametrize("tables", [
    {"t": T, "u": T.slice(1)}, types.MappingProxyType({"t": T, "u": T.slice(1)}), collections.OrderedDict(t=T, u=T.slice(1)),
    collections.UserDict(t=T, u=T.slice(1)), collections.ChainMap({"t": T}, {"u": T.slice(1), "t": T.slice(2)}), Lazy(),
], ids=lambda tables: type(tables).__name__)
def test_any_mapping(session, tables):
    sql = "SELECT (SELECT sum(x) FROM t) AS t, (SELECT sum(x) FROM u) AS u"
    assert pa.table(session.sql(sql, tables=tables).collect()).to_pylist() == [{"t": 6, "u": 5}]
    assert pa.table(session.execute(sql, tables=tables).table).to_pylist() == [{"t": 6, "u": 5}]
    assert session.tables() == []


@pytest.mark.parametrize(("tables", "message"), [
    ([("t", T)], "tables must be a mapping"), (T, "tables must be a mapping"), ("t", "tables must be a mapping"),
    ({1: T}, "a name is a str, not int"), (types.MappingProxyType({b"t": T}), "a name is a str, not bytes"), ({"t": 5}, "__arrow_c_stream__"),
])
def test_other_arguments(session, tables, message):
    for call in (session.sql, session.execute):
        with pytest.raises(TypeError, match=message):
            call("FROM t", tables=tables)


def test_an_error_of_the_mapping_reaches_the_caller(session):
    class Broken(Lazy):
        def __getitem__(self, name):
            raise LookupError("the store is gone")

    with pytest.raises(LookupError, match="the store is gone"):
        session.sql("FROM t", tables=Broken())
