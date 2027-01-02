# SPDX-License-Identifier: MIT
"""`hive_partitioning`: each folder such as `year=2024` in the path of a file is a column."""
import datetime as dt
import os
import sys

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")


@pytest.fixture(scope="module")
def session():
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        yield session


@pytest.fixture
def put(tmp_path):
    """Writes a file into folders of its own, and gives the pattern for all of them."""

    def write(path, **columns):
        file = tmp_path / path
        file.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(columns or {"x": [1]}), file)
        return (tmp_path / "**" / "*.parquet").as_posix()

    return write


def read(pattern, *options):
    return f"read_parquet('{pattern}', {', '.join(['hive_partitioning => true', *options])})"


def ask(session, sql):
    return pa.table(session.sql(sql).collect())


def test_folders_are_columns(session, put):
    put("year=2024/month=05/a.parquet", x=[1, 2])
    files = put("year=2023/month=12/b.parquet", x=[3])
    found = ask(session, f"SELECT * FROM {read(files)} ORDER BY x")
    assert found.schema.names == ["x", "year", "month"]
    assert found.to_pydict() == {"x": [1, 2, 3], "year": [2024, 2024, 2023], "month": ["05", "05", "12"]}
    assert ask(session, f"SELECT * FROM '{files}'").schema.names == ["x"]
    assert ask(session, f"SELECT * FROM read_parquet('{files}', hive_partitioning => false)").schema.names == ["x"]
    assert ask(session, f"SELECT year, count(*) AS n FROM {read(files)} GROUP BY year ORDER BY year").to_pydict() == {"year": [2023, 2024], "n": [1, 2]}
    assert ask(session, f"SELECT month FROM {read(files)} WHERE year = 2023 AND CAST(month AS INTEGER) > 6").to_pydict() == {"month": ["12"]}
    assert ask(session, f"SELECT year FROM {read(files)} WHERE year > 2024").num_rows == 0
    # Behind them comes the path, and a single file has them too.
    one = files.replace("**/*.parquet", "year=2023/month=12/b.parquet")
    assert ask(session, f"SELECT * FROM {read(one, 'filename => true')}").to_pylist() == [{"x": 3, "year": 2023, "month": 12, "filename": one}]  # No 05 beside it.


@pytest.mark.parametrize(
    ("folders", "kind", "values"),
    [
        (["1", "-5", "0", "9223372036854775807"], "int64", [1, -5, 0, 2**63 - 1]),
        (["1", "9223372036854775808"], "string", None),
        (["1", "007"], "string", None),
        (["-0", "1"], "string", None),
        (["1", "1.5"], "string", None),
        (["2024-05-31", "0001-01-01"], "date32[day]", [dt.date(2024, 5, 31), dt.date(1, 1, 1)]),
        (["2024-05-31", "2023-02-29"], "string", None),
        (["2024-05-31", "2024-5-31"], "string", None),
        (["2024-05-31", "7"], "string", None),
        (["", "7"], "string", None),
        (["7", "__HIVE_DEFAULT_PARTITION__"], "int64", [7, None]),
        (["__HIVE_DEFAULT_PARTITION__"], "string", [None]),
        (["S%C3%A3o%20Paulo", "a%2Fb", "50%", "%zz", "%FF"], "string", ["São Paulo", "a/b", "50%", "%zz", "%FF"]),
    ],
)
def test_types_over_all_files(session, put, folders, kind, values):
    for number, folder in enumerate(folders):
        files = put(f"k={folder}/a.parquet", nr=[number])
    found = ask(session, f"SELECT k FROM {read(files)} ORDER BY nr")
    assert str(found.schema.field("k").type) == kind
    assert found["k"].to_pylist() == (folders if values is None else values)


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux takes any bytes as a name")
def test_a_folder_that_is_no_text(session, tmp_path):
    folder = os.fsencode(tmp_path) + b"/k=a\xff"
    os.mkdir(folder)
    pq.write_table(pa.table({"x": [1]}), tmp_path / "a.parquet")
    os.rename(tmp_path / "a.parquet", folder + b"/a.parquet")
    assert ask(session, f"SELECT x FROM '{tmp_path}/**/*.parquet'").num_rows == 1
    with pytest.raises(ValueError, match=r"a folder has the name or value 'a\?', where the signs shown as \? are not valid UTF-8"):
        session.sql(f"SELECT x FROM {read(f'{tmp_path}/**/*.parquet')}")


def test_what_is_no_column(session, put):
    for path in ("a=b=c/x.parquet", "=5/x.parquet", "plain/k=5.parquet"):
        files = put(path)
    assert ask(session, f"SELECT * FROM {read(files)}").to_pydict() == {"x": [1, 1, 1]}


def test_a_folder_comes_before_a_column_of_the_files(session, put):
    put("year=2024/a.parquet", x=[1], YEAR=["old"], y=[5])
    files = put("year=2025/a.parquet", x=[2], y=[6])
    for options in ([], ["union_by_name => true"]):
        assert ask(session, f"SELECT * FROM {read(files, *options)} ORDER BY x").to_pydict() == {"x": [1, 2], "y": [5, 6], "year": [2024, 2025]}
    only = put("../other/day=3/a.parquet", day=[1, 2]).replace("**/*", "../other/day=3/a")
    assert ask(session, f"SELECT * FROM {read(only)}").to_pydict() == {"day": [3, 3]}


def test_paths_that_do_not_agree(session, put):
    put("year=2024/a.parquet", x=[1])
    files = put("month=3/b.parquet", x=[2])
    with pytest.raises(ValueError, match=r"year=2024[/\\]a.parquet' has a folder for 'year' and '.*month=3[/\\]b.parquet' does not. The option union_by_name reads NULL there"):
        session.sql(f"SELECT x FROM {read(files)}")
    found = ask(session, f"SELECT * FROM {read(files, 'union_by_name => true')} ORDER BY x")
    assert found.to_pydict() == {"x": [1, 2], "month": [None, 3], "year": [2024, None]}


def test_a_folder_of_some_files_and_a_column_of_others(session, put):
    """A NULL there would hide the values that the file has."""
    put("year=2024/a.parquet", x=[1])
    files = put("b.parquet", x=[2], Year=[2023])
    for run in (lambda: session.sql(f"SELECT x FROM {read(files, 'union_by_name => true')}"),
                lambda: session.scan_parquet(files, columns=["x"], hive_partitioning=True, union_by_name=True)):
        with pytest.raises(ValueError, match="'year' is a folder in the path of some files, and a column in '.*b.parquet', whose path does not have it"):
            run()
    put("b.parquet", x=[2], year=[[2023]])
    put("c.parquet", x=[3], year=["text"])
    with pytest.raises(ValueError, match="'year' is a folder in the path of some files, and a column in '.*b.parquet'"):
        session.sql(f"SELECT x FROM {read(files, 'union_by_name => true')}")
    put("c.parquet", x=[3])
    put("year=2024/a.parquet", x=[1], year=[7])
    files = put("b.parquet", x=[2])
    assert ask(session, f"SELECT * FROM {read(files, 'union_by_name => true')} ORDER BY x").to_pydict() == {"x": [1, 2, 3], "year": [2024, None, None]}


def test_a_list_in_some_files_under_the_name_of_a_folder(session, put):
    """The file without the folder does not have the column either, so nothing is hidden."""
    put("year=2024/a.parquet", x=[1], year=[[7]])
    files = put("b.parquet", x=[2])
    assert ask(session, f"SELECT * FROM {read(files, 'union_by_name => true')} ORDER BY x").to_pydict() == {"x": [1, 2], "year": [2024, None]}


@pytest.mark.parametrize("bad", [0, 1, 2, 3, 4])
def test_places_of_columns_that_cannot_be_read(session, put, bad):
    """Names by place, where two columns give way to folders and the types of one that stays differ."""
    for folder, value in (("k=1/m=3", 5), ("k=2/m=4", "text")):
        columns = {"k": [0], "a": [10], "m": [0], "b": [20], "c": [30]}
        columns[list(columns)[bad]] = [value]
        files = put(f"{folder}/x.parquet", **columns)
    left = [name for name in "abc" if name != list(columns)[bad]]
    source = f"{read(files)} AS t(one, two, three, four, five)"
    names = dict(zip("abckm", ["one", "two", "three", "four", "five"]))
    for name, value in {"a": [10, 10], "b": [20, 20], "c": [30, 30], "k": [1, 2], "m": [3, 4]}.items():
        if name in left or name in "km":
            assert ask(session, f"SELECT {names[name]} AS v FROM {source} ORDER BY four")["v"].to_pylist() == value
        else:
            with pytest.raises(ValueError, match=f"'{name}'"):
                session.sql(f"SELECT {names[name]} FROM {source}")


@pytest.mark.parametrize("options", [[], ["union_by_name => true"]], ids=["plain", "union_by_name"])
def test_a_name_twice(session, put, options):
    files = put("k=1/K=2/a.parquet")
    with pytest.raises(ValueError, match="has two folders for 'k'"):
        session.sql(f"SELECT x FROM {read(files, *options)}")
    others = [put("../n/Year=1/a.parquet"), put("../n/year=2/a.parquet")][0].replace("**", "../n/**")
    with pytest.raises(ValueError, match=r"year=2[/\\]a.parquet' has 'year' and not 'Year' as others"):
        session.sql(f"SELECT x FROM {read(others, *options)}")


def test_files_whose_columns_differ(session, put):
    put("year=1/a.parquet", x=[1], y=[1])
    files = put("year=2/a.parquet", x=[2], y=["text"])
    assert ask(session, f"SELECT x, year FROM {read(files)} ORDER BY x").to_pydict() == {"x": [1, 2], "year": [1, 2]}
    with pytest.raises(ValueError, match="'y'"):
        session.sql(f"SELECT y FROM {read(files)}")
    query = session.scan_parquet(files, columns=["year", "x"], hive_partitioning=True)
    with pytest.raises(ValueError, match="cannot read the column 'y' of these Parquet files together"):
        session.scan_parquet(files, columns=["y", "year"], hive_partitioning=True)
    assert pa.table(query.collect()).to_pydict() == {"year": [1, 2], "x": [1, 2]}


def test_scan_parquet(session, put):
    put("year=1/a.parquet", x=[1], y=[3])
    files = put("year=2/a.parquet", x=[2], y=[4])

    def scan(**options):
        return pa.table(session.scan_parquet(files, hive_partitioning=True, **options).collect())

    assert scan().to_pydict() == {"x": [1, 2], "y": [3, 4], "year": [1, 2]}
    assert pa.table(qe.scan_parquet(files, hive_partitioning=True).filter(qe.col("year") == 2).collect())["x"].to_pylist() == [2]
    assert scan(columns=["year", "y"]).schema.names == ["year", "y"]
    assert scan(columns=["year"]).to_pydict() == {"year": [1, 2]}
    assert scan(columns=["y"]).to_pydict() == {"y": [3, 4]}
    assert scan(columns=[]).num_columns == 0 and scan(columns=[]).num_rows == 2
    with pytest.raises(TypeError):
        session.scan_parquet(files, hive_partitioning=None)  # Left free, so that it can get a meaning.
    for columns, message in ((["year", "year"], "duplicate Parquet column: year"), (["x", "x"], "duplicate Parquet column: x"), (["z"], "unknown Parquet column: z")):
        with pytest.raises(ValueError, match=message):
            scan(columns=columns)


@pytest.mark.parametrize("union", [False, True])
def test_no_columns_still_check_the_folders(session, put, union):
    def count(files):
        return pa.table(session.scan_parquet(files, columns=[], hive_partitioning=True, union_by_name=union).collect()).num_rows

    put("year=1/a.parquet", x=[1, 2])
    files = put("month=2/a.parquet", x=[3])
    if union:
        assert count(files) == 3
    else:
        with pytest.raises(ValueError, match="does not. The option union_by_name reads NULL there"):
            count(files)
    put("year=1/Year=2/a.parquet", x=[1])
    with pytest.raises(ValueError, match="has two folders for 'year'"):
        count(files)


def test_a_view(session, put):
    put("year=1/a.parquet", x=[1])
    files = put("year=2/a.parquet", x=[2])
    session.execute(f"CREATE OR REPLACE VIEW by_year AS SELECT * FROM {read(files)}")
    assert ask(session, "SELECT x FROM by_year WHERE year = 2").to_pydict() == {"x": [2]}


@pytest.mark.parametrize(
    ("condition", "instead"),
    [
        ("month = 5", "CAST(month AS BIGINT) = 5"),
        ("5 < month", "5 < CAST(month AS BIGINT)"),
        ("t.month > -5", "CAST(t.month AS BIGINT) > -5"),
        ("month = 5.5", "CAST(month AS DOUBLE) = 5.5"),
        ("month = x", "CAST(month AS BIGINT) = x"),
        ("x + 1 = month", "... = CAST(month AS BIGINT)"),
        ("month IN (5, 6)", "CAST(month AS BIGINT) IN (5, 6)"),
        ("month NOT IN (5)", "CAST(month AS BIGINT) NOT IN (5)"),
        ("month BETWEEN 1 AND 6", "CAST(month AS BIGINT) BETWEEN 1 AND 6"),
    ],
)
def test_a_text_beside_a_number(session, put, condition, instead):
    """Nobody can know whether the `05` of a folder is a number, so the error says what to write."""
    files = put("month=05/a.parquet", x=[5])
    with pytest.raises(TypeError) as error:
        session.sql(f"SELECT x FROM {read(files)} AS t WHERE {condition}")
    assert f"{'t.' * ('t.' in condition)}month is a text; to compare it as a number, write {instead}" in str(error.value).split("\n")[0]
    if "..." not in instead:
        ask(session, f"SELECT x FROM {read(files)} AS t WHERE {instead}")
