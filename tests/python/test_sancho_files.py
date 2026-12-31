"""Programs in Sancho that use other files. What the names mean is tested in tests/sancho/use.test, and this is what Python has to do with it."""
from types import MappingProxyType

import pyarrow as pa
import pytest

import quixote as qe

FILES = {"my library/prices.sancho": "let _cents = 100\n\nfunction in_cents(price) = price * _cents\n",
         "bars.sancho": 'use in_cents from "my library/prices.sancho"\n\ntable tops(T): each group of T by sym\n  top = in_cents(max(price))\n'}
PROGRAM = """use tops from "bars.sancho"

input trades
  sym : text
  price : float

table result = tops(trades)
"""


@pytest.fixture
def session():
    with qe.Session() as session:
        session.register("trades", pa.table({"sym": ["A", "A", "B"], "price": [1.5, 2.0, 4.0]}))
        yield session


@pytest.mark.parametrize("files", [FILES, MappingProxyType(FILES), {**FILES, "never used": "this is no Sancho"}])
def test_the_caller_gives_the_texts(session, files):
    assert session.sancho(PROGRAM, files=files).to_arrow().to_pylist() == [{"sym": "A", "top": 200.0}, {"sym": "B", "top": 400.0}]
    assert session.check_sancho(PROGRAM, files=files) == []


def test_a_file_that_is_not_there(session, tmp_path, monkeypatch):
    # Not even if the folder has one: a program that somebody else wrote reads nothing from the disk.
    (tmp_path / "bars.sancho").write_text(FILES["bars.sancho"])
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValueError, match=r"line 1, column 15: there is no file 'bars.sancho'\n.*as `files`"):
        session.sancho(PROGRAM)
    # The mistake can be in a file, too.
    with pytest.raises(ValueError, match=r"^Sancho error in bars.sancho at line 1, column 19: there is no file 'my library/prices.sancho'"):
        session.sancho(PROGRAM, files={"bars.sancho": FILES["bars.sancho"]})


@pytest.mark.parametrize("files", [["bars.sancho"], "bars.sancho", {"bars.sancho": b"let x = 1"}, {1: "let x = 1"}, {"bars.sancho": None}])
def test_files_are_names_and_texts(session, files):
    with pytest.raises(TypeError, match="files must be a mapping of names to texts"):
        session.sancho(PROGRAM, files=files)


def test_a_mistake_names_its_file(session):
    wrong = {**FILES, "bars.sancho": FILES["bars.sancho"].replace("max(price)", "max(prize)")}
    mistake, = session.check_sancho(PROGRAM, files=wrong)
    assert {key: mistake[key] for key in ("kind", "file", "line", "column", "end_line", "end_column", "message")} == {
        "kind": "invalid", "file": "bars.sancho", "line": 4, "column": 22, "end_line": 4, "end_column": 27, "message": "there is no 'prize' here"}
    assert mistake["uses"] == [{"function": "tops", "file": None, "line": 7, "column": 16, "end_line": 7, "end_column": 20}]
    own, = session.check_sancho(PROGRAM.replace("tops(trades)", "tops(quotes)"), files=FILES)
    assert (own["file"], own["line"], own["column"]) == (None, 7, 21)


def test_adbc_has_no_files():
    dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    adbc = pytest.importorskip("quixote.adbc")
    with adbc.connect() as connection, connection.cursor(adbc_stmt_kwargs={"quixote.statement.language": "sancho"}) as cursor:
        with pytest.raises(dbapi.Error, match="there is no file 'bars.sancho'"):
            cursor.execute(PROGRAM)
