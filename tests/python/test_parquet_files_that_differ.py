# SPDX-License-Identifier: MIT
"""Files of one table whose columns differ in type or name, or are missing in some. Only a query that reads such a column fails,
and with `union_by_name` none does if the files have a common type."""
import datetime as dt
from decimal import Decimal
import itertools

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

EDGE = 2**53


def times(unit):
    return pa.timestamp(unit)


# Of each type a few values that all wider types can hold.
VALUES = {
    pa.int8(): [-128, 0, None, 127], pa.int16(): [-(2**15), 7, None, 2**15 - 1], pa.int32(): [-(2**31), 7, None, 2**31 - 1], pa.int64(): [-EDGE, 7, None, EDGE, 2**62, -(2**63)],
    pa.uint8(): [0, 7, None, 255], pa.uint16(): [0, 7, None, 65535], pa.uint32(): [0, 7, None, 2**32 - 1], pa.uint64(): [0, 7, None, 2**63, 2**64 - 2048],
    pa.float32(): [-1.5, 7.0, None, float("inf"), 2.0**-149], pa.float64(): [-0.1, 7.0, None, float("-inf"), 1e300],
    pa.date32(): [dt.date(1677, 12, 1), dt.date(1970, 1, 1), None, dt.date(2262, 1, 1)], times("ms"): [-1, 0, None, 10**12], times("us"): [-1, 0, None, 10**15], times("ns"): [-1, 0, None, 10**18],
    pa.timestamp("ms", "UTC"): [-1, 0, None, 10**12], pa.timestamp("us", "UTC"): [-1, 0, None, 10**15],
    pa.duration("s"): [-1, 0, None, 10**9], pa.duration("ms"): [-1500, 7, None, 10**12], pa.duration("us"): [-1500, 7, None, 10**15], pa.duration("ns"): [-1500, 7, None, 10**18],
    pa.time32("ms"): [0, 1, None, 86_399_999], pa.time64("us"): [0, 1, None, 86_399_999_999], pa.time64("ns"): [0, 1, None, 86_399_999_999_999],
    pa.decimal128(5, 2): [Decimal("-1.25"), 0, None, Decimal("999.99")], pa.decimal128(12, 2): [Decimal("-1.25"), 0, None, Decimal("9999999999.99")], pa.decimal128(12, 3): [Decimal("0.125"), None],
    pa.decimal128(9, 0): [-(10**9 - 1), 7, None, 10**9 - 1], pa.decimal128(27, 4): [Decimal("-99999999999999999999999.9999"), 7, None, Decimal("0.0001")], pa.decimal128(38, 0): [-(10**38 - 1), 7, None, 10**38 - 1],
    pa.string(): ["", "a", None], pa.large_string(): ["", "b", None], pa.binary(): [b"", b"\xff", None], pa.bool_(): [True, None, False],
}
FORMS = {
    "dictionary": {}, "plain": {"use_dictionary": False}, "delta": {"use_dictionary": False, "column_encoding": "DELTA_BINARY_PACKED", "store_decimal_as_integer": True},
    "split": {"use_dictionary": False, "column_encoding": "BYTE_STREAM_SPLIT", "data_page_version": "2.0"},
}


@pytest.fixture(scope="module")
def session():
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        yield session


def rows(query):
    result = pa.table(query.collect())
    result.validate(full=True)
    return result


def write(folder, **files):
    """A file for each name, whose columns are given."""
    paths = []
    for name, columns in files.items():
        paths.append(str(folder / f"{name}.parquet"))
        pq.write_table(pa.table(columns), paths[-1])
    return paths


def read(paths, **options):
    names = ", ".join(f"'{path}'" for path in paths)
    return f"read_parquet([{names}]{''.join(f', {name} => {value}' for name, value in options.items())})"


def ticks(column):
    """The values, and times as numbers, so that Python does not cut nanoseconds."""
    if pa.types.is_temporal(column.type):
        return column.combine_chunks().cast(pa.int32() if column.type.bit_width == 32 else pa.int64()).to_pylist()
    return column.to_pylist()


PAIRS = list(itertools.permutations(VALUES, 2))


@pytest.mark.parametrize("form", FORMS)
def test_every_pair_of_types(session, tmp_path, form):
    """The type is that of UNION ALL, and so are the values, or the files have no common type."""
    writes = {}
    for number, (kind, values) in enumerate(VALUES.items()):
        array = pa.array(values, kind)
        options = FORMS[form]
        encoding = options.get("column_encoding")
        decimal = pa.types.is_decimal(kind)
        physical = pa.types.is_integer(kind) or pa.types.is_temporal(kind) or (decimal and kind.precision <= 18)
        if encoding and not (physical if encoding.startswith("DELTA") else physical or decimal or pa.types.is_floating(kind)):
            options = {"use_dictionary": False}
        writes[kind] = tmp_path / f"{number}.parquet"
        pq.write_table(pa.table({"x": array, "n": [number] * len(array)}), writes[kind], row_group_size=2, **options)
    joined = 0
    for one, other in PAIRS:
        paths = [writes[one], writes[other]]
        assert rows(session.sql(f"SELECT sum(n) AS n FROM {read(paths)}")).num_rows == 1
        try:
            expected = rows(session.sql(f"SELECT x FROM '{paths[0]}' UNION ALL SELECT x FROM '{paths[1]}'")).column("x")
        except TypeError:
            expected = None
        if pa.int64() in (one, other) and any(map(pa.types.is_duration, (one, other))):
            expected = pa.array(VALUES[one] + VALUES[other], pa.int64())  # A file does not say that its numbers are lengths of time.
        try:
            got = rows(session.scan_parquet(paths, columns=["x"], union_by_name=True)).column("x")
        except ValueError as error:
            assert "cannot read the column 'x' of these Parquet files together" in str(error) and str(paths[0]) in str(error) and str(paths[1]) in str(error)
            # Few decimals are exactly a DOUBLE.
            assert expected is None or (pa.types.is_floating(expected.type) and (pa.types.is_decimal(one) or pa.types.is_decimal(other))), (one, other, expected.type)
            continue
        joined += 1
        same = got.type == expected.type or {got.type, expected.type} == {pa.string(), pa.large_string()}
        assert same and ticks(got) == ticks(expected), (one, other)
        # A condition on the numbers of the common type, which the statistics of both files answer.
        for value in (None if pa.types.is_boolean(got.type) or pa.types.is_binary(got.type) else ticks(got)):
            if value is None or pa.types.is_temporal(got.type) or value == float("inf"):
                continue
            for operator in ("<", "=", ">="):
                literal = f"'{value}'" if isinstance(value, (str, float)) else str(value)
                query = f"SELECT x FROM {{}} WHERE x {operator} CAST({literal} AS {'DOUBLE' if pa.types.is_floating(got.type) else 'VARCHAR' if isinstance(value, str) else f'DECIMAL(38, {got.type.scale if pa.types.is_decimal(got.type) else 0})'})"
                found = rows(session.sql(query.format(read(paths, union_by_name="true")))).column("x")
                wanted = [x for x in got.to_pylist() if x is not None and {"<": x < value, "=": x == value, ">=": x >= value}[operator]]
                assert sorted(found.to_pylist()) == sorted(wanted), (one, other, operator, value)
    # Numbers, but for the decimals beside the two floating-point types and for the pairs that need more than 38 digits, dates beside
    # timestamps, timestamps, times, lengths of time, also beside BIGINT, and texts.
    assert joined == (16 * 15 - 2 * 6 * 2 - 2 * 4) + 2 * 5 + 5 * 4 + 3 * 2 + 4 * 3 + 2 * 4 + 2


@pytest.mark.parametrize("kinds", [(pa.int64(), pa.uint64(), pa.float64()), (pa.uint64(), pa.int8(), pa.float32()), (pa.int8(), pa.uint8(), pa.uint32()), (pa.date32(), times("ns"), pa.timestamp("ms", "UTC")),
                                   (pa.duration("s"), pa.duration("ns"), pa.duration("ms")), (pa.duration("ms"), pa.int64(), pa.duration("ms")), (pa.nulls(1).type, pa.duration("us"), pa.duration("s")),
                                   (pa.nulls(1).type, pa.int16(), pa.float32()), (pa.int32(), pa.uint32(), pa.decimal128(9, 2)), (pa.int64(), pa.uint64(), pa.decimal128(3, 1)), (pa.string(), pa.nulls(1).type, pa.large_string())], ids=str)
def test_the_order_of_the_files_does_not_matter(session, tmp_path, kinds):
    paths = [tmp_path / f"{i}.parquet" for i in range(3)]
    for i, (path, kind) in enumerate(zip(paths, kinds)):
        pq.write_table(pa.table({"i": [i], "x": pa.nulls(1) if pa.types.is_null(kind) else pa.array(["7" if pa.types.is_large_string(kind) or pa.types.is_string(kind) else 7], kind)}), path)
    answers = {str((result.schema.field("x").type, sorted(zip(result["i"].to_pylist(), ticks(result["x"]))))) for order in itertools.permutations(paths) for result in [rows(session.scan_parquet(list(order), union_by_name=True))]}
    assert len(answers) == 1, answers


@pytest.mark.parametrize("integers", [False, True], ids=["bytes", "integers"])
def test_row_groups_of_decimals_and_integers_are_left_out(session, tmp_path, integers):
    """The bounds of each file are those of the common type, whatever bytes the file has for them."""
    paths = [str(tmp_path / f"{name}.parquet") for name in ("i", "u", "small", "large")]
    columns = [pa.array(range(0, 1000), pa.int64()), pa.array([2**64 - 1 - i for i in range(1000)], pa.uint64()), pa.array([Decimal(i) / 100 for i in range(1000)], pa.decimal128(9, 2)), pa.array(range(10**30, 10**30 + 1000), pa.decimal128(34, 0))]
    for path, column in zip(paths, columns):
        pq.write_table(pa.table({"x": column}), path, row_group_size=100, store_decimal_as_integer=integers)
    source = read(paths, union_by_name="true")
    assert rows(session.sql(f"SELECT x FROM {source} LIMIT 0")).schema.field("x").type == pa.decimal128(36, 2)
    for condition, count, groups in (("x = 250", 1, 1), ("x = 2.5", 1, 2), ("x = 2.5 OR x = 250", 2, 3), ("x > 18446744073709551600 AND x < 18446744073709551616", 15, 1), (f"x >= {10**30 + 950}", 50, 1), ("x BETWEEN 9.95 AND 10.5", 6, 2)):
        result = session.sql(f"SELECT x FROM {source} WHERE {condition}").collect(profile=True)
        scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
        assert (pa.table(result).num_rows, scan["row_groups_total"] - scan["row_groups_pruned"]) == (count, groups), condition
    ends = rows(session.sql(f"SELECT min(x) AS low, max(x) AS high, count(x) AS n FROM {source}")).to_pylist()
    assert ends == [{"low": Decimal("0.00"), "high": Decimal(10**30 + 999), "n": 4000}]


def test_lengths_of_time(session, tmp_path):
    """Each file is compared in the unit of all, and its row groups are left out in its own one."""
    ends = [-1500, -1, 0, 1, 1499, 1500, 1501, 86_400_000]
    lengths = {unit: [end * 1000 // per for end in ends if end * 1000 % per == 0] for unit, per in (("s", 10**6), ("ms", 1000), ("us", 1))}
    paths = []
    for unit, values in lengths.items():
        paths.append(str(tmp_path / f"{unit}.parquet"))
        pq.write_table(pa.table({"x": pa.array(values, pa.duration(unit)), "k": [unit] * len(values)}), paths[-1], row_group_size=1)
    known = [(unit, value * per) for unit, per in (("s", 10**6), ("ms", 1000), ("us", 1)) for value in lengths[unit]]
    source = read(paths, union_by_name="true")
    for text, micros in (("1.5 seconds", 1_500_000), ("0.0005 seconds", 500), ("1 day", 86_400_000_000), ("-1.5 seconds", -1_500_000)):
        for operator, holds in (("=", lambda x: x == micros), ("<", lambda x: x < micros), (">=", lambda x: x >= micros)):  # noqa: B023
            found = rows(session.sql(f"SELECT k, x FROM {source} WHERE x {operator} '{text}'"))
            assert found["x"].type == pa.duration("us") and sorted(zip(found["k"].to_pylist(), ticks(found["x"]))) == sorted(row for row in known if holds(row[1])), (operator, text)
    assert ticks(rows(session.sql(f"SELECT sum(x) AS s FROM {source}"))["s"]) == [sum(x for _, x in known)]
    # Without the option, only the column fails. Beside a file with numbers, two units have no type at all.
    numbers = tmp_path / "n.parquet"
    pq.write_table(pa.table({"x": [5], "k": ["n"]}), numbers)
    for order in itertools.permutations([*paths[1:], str(numbers)]):
        for options in ({}, {"union_by_name": "true"}):
            assert rows(session.sql(f"SELECT count(*) AS n FROM {read(order, **options)}")).to_pylist() == [{"n": 17}]
            with pytest.raises(ValueError, match=r"cannot read the column 'x' of these Parquet files together: it is duration.* and duration.*Read these files apart"):
                session.sql(f"SELECT x FROM {read(order, **options)}")
    far = write(tmp_path, far={"x": pa.array([10**12], pa.duration("s"))}, near={"x": pa.array([1], pa.duration("ns"))})
    with pytest.raises(ValueError, match=r"outside of the range of its type duration\(ns\), in file .*far.parquet"):
        rows(session.scan_parquet(far, union_by_name=True))


@pytest.mark.parametrize("options", [{}, {"union_by_name": "true"}], ids=["plain", "union_by_name"])
def test_conditions_on_a_field_of_a_struct(session, tmp_path, options):
    """The scan reads the field alone, from files that have the struct in another place and under a name in other letters."""
    shops = [None if i == 5 else {"size": None if i == 2 else i, "note": f"n{i}", "at": {"x": i / 2}} for i in range(12)]
    parts = [{"k": range(4), "shop": shops[:4], "fee": [0.5] * 4}, {"fee": [1] * 4, "Shop": shops[4:8], "k": range(4, 8)}, {"extra": ["e"] * 4, "k": range(8, 12), "SHOP": shops[8:], "fee": [2.5] * 4}]
    paths = []
    for i, part in enumerate(parts):
        paths.append(str(tmp_path / f"{i}.parquet"))
        pq.write_table(pa.table(part), paths[-1], row_group_size=1)
    source = read(paths, **options)
    known = [(i, *((shop["size"], shop["note"], shop["at"]["x"]) if shop else (None, None, None))) for i, shop in enumerate(shops)]
    conditions = {"shop.size > 2": lambda k, size, note, x: size is not None and size > 2, "shop.size = 9 OR shop.at.x < 1": lambda k, size, note, x: size == 9 or (x is not None and x < 1),
                  "shop.note IN ('n1', 'n6', 'n10')": lambda k, size, note, x: note in ("n1", "n6", "n10"), "shop.size IS NULL": lambda k, size, note, x: size is None, "shop IS NULL": lambda k, size, note, x: note is None,
                  "shop.at.x BETWEEN 1.5 AND 4 AND k <> 7": lambda k, size, note, x: x is not None and 1.5 <= x <= 4 and k != 7}
    for condition, holds in conditions.items():
        result = session.sql(f"SELECT k, shop.size AS size, shop.note AS note, shop.at.x AS x FROM {source} WHERE {condition} ORDER BY k").collect(profile=True)
        assert [tuple(row.values()) for row in pa.table(result).to_pylist()] == [row for row in known if holds(*row)], condition
        if condition == "shop.size > 2":
            assert sum(op["row_groups_pruned"] for op in result.profile.operators if op["name"] == "ParquetScan") >= 2
        assert rows(session.sql(f"SELECT count(*) AS n, sum(shop.size) AS s FROM {source} WHERE {condition}")).to_pylist() == [
            {"n": sum(holds(*row) for row in known), "s": sum(row[1] or 0 for row in known if holds(*row)) if any(holds(*row) and row[1] is not None for row in known) else None}], condition
    fees = f"SELECT sum(fee) AS s FROM {source} WHERE shop.size >= 6"
    if options:
        assert rows(session.sql(fees)).to_pylist() == [{"s": 1 + 1 + 4 * 2.5}]
        assert rows(session.sql(f"SELECT extra, shop.note AS note FROM {source} WHERE shop.at.x = 5 OR shop.at.x = 0 ORDER BY note")).to_pylist() == [{"extra": None, "note": "n0"}, {"extra": "e", "note": "n10"}]
    else:
        with pytest.raises(ValueError, match="cannot read the column 'fee'"):
            session.sql(fees)
    # A struct with another field, and a file without it. Neither can be read, and the other columns can.
    odd = write(tmp_path, odd={"k": [20], "shop": [{"size": 1.5, "note": "o", "at": {"x": 0.0}}]}, none={"k": [30]})
    for path, error, text in ((odd[0], ValueError, "it is struct<size: int64.* and struct<size: float64"), (odd[1], (ValueError, NotImplementedError), "has it and .*none.parquet' does not")):
        more = read([paths[0], path], **options)
        assert rows(session.sql(f"SELECT count(*) AS n, max(k) AS k FROM {more}")).to_pylist() == [{"n": 5, "k": 20 if path == odd[0] else 30}]
        for query in (f"SELECT k FROM {more} WHERE shop.size > 2", f"SELECT shop.note FROM {more}"):
            with pytest.raises(error, match=f"cannot read the column 'shop' of these Parquet files together: .*{text}"):
                session.sql(query)


def test_only_a_query_that_reads_the_column_fails(session, tmp_path):
    a, b = paths = write(tmp_path, a={"fare": [1.5, 2.5], "riders": [1, 2]}, b={"fare": [3.5], "riders": [1.0]})
    session.register("trips", paths)
    for source in (read(paths), f"'{tmp_path}/*.parquet'", "trips"):
        assert rows(session.sql(f"SELECT count(*) AS n, sum(fare) AS s FROM {source}")).to_pylist() == [{"n": 3, "s": 7.5}]
        assert rows(session.sql(f"SELECT * EXCLUDE (riders) FROM {source} WHERE fare > 2")).to_pylist() == [{"fare": 2.5}, {"fare": 3.5}]
        for query in (f"SELECT sum(riders) FROM {source}", f"SELECT * FROM {source}", f"SELECT fare FROM {source} WHERE Riders = 1"):
            with pytest.raises(ValueError) as error:
                session.sql(query)
            assert f"it is int64 in '{a}' and float64 in '{b}'. The option union_by_name reads it as float64" in str(error.value)
    assert {row["column_name"]: row["column_type"] for row in rows(session.sql("DESCRIBE trips")).to_pylist()} == {"fare": "float64", "riders": "int64 or float64 (cannot be read)"}
    assert rows(session.scan_parquet(paths, columns=["fare"])).column("fare").to_pylist() == [1.5, 2.5, 3.5]
    for columns in (None, ["riders"], ["fare", "riders"]):
        with pytest.raises(ValueError, match="cannot read the column 'riders'"):
            session.scan_parquet(paths, columns=columns)
    assert rows(session.sql(f"SELECT sum(riders) AS s FROM {read(paths, union_by_name='true')}")).to_pylist() == [{"s": 4.0}]


def test_no_column_can_be_read(session, tmp_path):
    paths = write(tmp_path, a={"x": ["a"]}, b={"x": [1, 2]})
    assert rows(session.sql(f"SELECT count(*) AS n FROM {read(paths)}")).to_pylist() == [{"n": 3}]
    with pytest.raises(ValueError, match="utf8 in .* and int64 in .*Read these files apart and cast"):
        session.sql(f"SELECT x FROM {read(paths, union_by_name='true')}")


def test_missing_columns(session, tmp_path):
    paths = write(tmp_path, a={"k": [1], "old": ["x"]}, b={"k": [2]}, c={"new": [0.5], "k": [3], "tags": [["t"]]})
    query = f"SELECT * EXCLUDE (tags) FROM {read(paths, union_by_name='true')} ORDER BY k"
    assert rows(session.sql(query)).to_pylist() == [{"k": 1, "old": "x", "new": None}, {"k": 2, "old": None, "new": None}, {"k": 3, "old": None, "new": 0.5}]
    assert rows(session.scan_parquet(paths, columns=["new", "k"], union_by_name=True)).to_pylist() == [{"new": None, "k": 1}, {"new": None, "k": 2}, {"new": 0.5, "k": 3}]
    assert rows(session.sql(f"SELECT k FROM {read(paths, union_by_name='true')} WHERE new IS NULL AND old IS NULL")).to_pylist() == [{"k": 2}]
    # A list has no NULL for a whole file yet.
    with pytest.raises(NotImplementedError, match="c.parquet' has it and '.*a.parquet' does not, and a NULL for a list"):
        session.sql(f"SELECT tags FROM {read(paths, union_by_name='true')}")
    assert rows(session.sql(f"SELECT sum(k) AS s FROM {read(paths)}")).to_pylist() == [{"s": 6}]
    for name, has, lacks in (("old", "a", "b"), ("new", "c", "a")):
        with pytest.raises(ValueError, match=f"{has}.parquet' has it and '.*{lacks}.parquet' does not. The option union_by_name reads it as NULL there"):
            session.sql(f"SELECT {name} FROM {read(paths)}")
    with pytest.raises(ValueError, match="unknown Parquet column: none"):
        session.scan_parquet(paths, columns=["none"], union_by_name=True)


def test_a_column_without_values_has_the_type_of_the_other_files(session, tmp_path):
    paths = write(tmp_path, a={"x": pa.nulls(2), "y": pa.nulls(2)}, b={"x": ["text"], "y": pa.nulls(1)}, c={"x": pa.array(["large"], pa.large_string()), "y": pa.nulls(1)})
    for order in itertools.permutations(paths):
        result = rows(session.scan_parquet(list(order), union_by_name=True))
        assert sorted(result.column("x").to_pylist(), key=str) == [None, None, "large", "text"] and result.column("y").to_pylist() == [None] * 4
        assert result.schema.types == [pa.large_string(), pa.int32()]
    with pytest.raises(ValueError, match="int32 without any value in .* and utf8 in"):
        session.sql(f"SELECT x FROM {read(paths)}")


@pytest.mark.parametrize("values", [pa.array([[1]]), pa.array([{"a": 1}]), pa.array([[(1, 2)]], pa.map_(pa.int64(), pa.int64()))], ids=["list", "struct", "map"])
@pytest.mark.parametrize("order", ["vn", "nv", "nvn", "vnm"])
def test_a_nested_column_without_values_in_one_file(session, tmp_path, values, order):
    """It cannot be read yet, with the option or without it. The other columns can."""
    kinds = {"v": {"k": [1], "x": values}, "n": {"k": [2], "x": pa.array([None], pa.null())}, "m": {"k": [3]}}
    paths = write(tmp_path, **{f"{kind}{i}": kinds[kind] for i, kind in enumerate(order)})
    for options in ({}, {"union_by_name": "true"}):
        source = read(paths, **options)
        assert rows(session.sql(f"SELECT count(*) AS n, sum(k) AS s FROM {source}")).to_pylist() == [{"n": len(order), "s": sum(kinds[kind]["k"][0] for kind in order)}]
        with pytest.raises(NotImplementedError, match="cannot read the column 'x' of these Parquet files together: it is .* without any value in .* and a NULL for a list, struct or map is not supported there yet"):
            session.sql(f"SELECT x FROM {source}")
    # Of the very type, a column without values is read as it is.
    alike = write(tmp_path, w={"k": [1], "x": values}, z={"k": [2], "x": pa.nulls(1, values.type)})
    for options in ({}, {"union_by_name": "true"}):
        assert rows(session.sql(f"SELECT x FROM {read(alike, **options)} ORDER BY k"))["x"].to_pylist() == [values[0].as_py(), None]


def test_names_that_differ_in_letter_case(session, tmp_path):
    paths = write(tmp_path, a={"k": [1], "airport_fee": [1.0]}, b={"Airport_Fee": [2.0], "K": [2]})
    for options in ({}, {"union_by_name": "true"}):
        assert rows(session.sql(f"SELECT * FROM {read(paths, **options)}")).to_pylist() == [{"k": 1, "airport_fee": 1.0}, {"k": 2, "airport_fee": 2.0}]
    assert rows(session.scan_parquet(paths, columns=["airport_fee"])).to_pylist() == [{"airport_fee": 1.0}, {"airport_fee": 2.0}]
    # A file can have both names. Then each is the column of its very name.
    both = write(tmp_path, c={"x": [1]}, d={"X": [20], "x": [2]}, e={"x": [3], "X": [30]})
    result = rows(session.scan_parquet(both, union_by_name=True))
    assert result.schema.names == ["x", "X"] and [column.to_pylist() for column in result.columns] == [[1, 2, 3], [None, 20, 30]]
    # Also if only one of them is asked for: the other one must not take its place.
    for name, values in (("X", [None, 20, 30]), ("x", [1, 2, 3])):
        assert rows(session.scan_parquet(both, columns=[name], union_by_name=True)).to_pydict() == {name: values}
    with pytest.raises(ValueError, match="cannot read the column 'X' of these Parquet files together: '.*d.parquet' has it and '.*c.parquet' does not"):
        session.scan_parquet(both, columns=["X"])
    kinds = write(tmp_path, h={"x": pa.array([1.5], pa.float32())}, i={"X": [7], "x": pa.array([2.5], pa.float32())})
    assert rows(session.scan_parquet(kinds, columns=["X"], union_by_name=True)).to_pydict() == {"X": [None, 7]}
    # So a third spelling is a third column.
    apart = write(tmp_path, f={"Ab": [1], "aB": [10]}, g={"AB": [2]})
    assert rows(session.scan_parquet(apart, union_by_name=True)).to_pylist() == [{"Ab": 1, "aB": 10, "AB": None}, {"Ab": None, "aB": None, "AB": 2}]


@pytest.mark.parametrize("kinds", [(pa.float32(), pa.float32(), pa.int64(), pa.float32()), (pa.float32(), pa.float32(), pa.float32(), pa.float64()),
                                   (pa.int64(), pa.int16(), pa.float32(), pa.float64()), (pa.int16(), pa.int64(), pa.int64(), pa.int16())], ids=["narrow", "alike", "mixed", "whole"])
def test_every_pair_of_files_with_such_names(session, tmp_path, kinds):
    """If a file has both names, each is a column of its own, and it is NULL where a file has only the other one. Else both are one."""
    sets = [(), ("a",), ("A",), ("a", "A"), ("A", "a")]
    for number, names in enumerate(itertools.product(sets, sets)):
        cells = [{name: 10 * (file + 1) + place for place, name in enumerate(own)} for file, own in enumerate(names)]
        types = [dict(zip(("a", "A"), pair)) for pair in (kinds[:2], kinds[2:])]
        paths = write(tmp_path, **{f"{number}_{file}": {"k": [file], **{name: pa.array([value], types[file][name]) for name, value in own.items()}} for file, own in enumerate(cells)})
        apart = any(len(own) == 2 for own in names)
        found = dict.fromkeys(names[0] + names[1]) if apart else dict.fromkeys((names[0] or names[1])[:1])
        expected = {name: [own.get(name) if apart else next(iter(own.values()), None) for own in cells] for name in found}
        every = rows(session.scan_parquet(paths, union_by_name=True).sort("k"))
        assert every.schema.names == ["k", *expected] and every.to_pydict() == {"k": [0, 1], **expected}, names
        for name, values in expected.items():
            assert rows(session.scan_parquet(paths, columns=["k", name], union_by_name=True).sort("k")).to_pydict() == {"k": [0, 1], name: values}, (names, name)
            if not apart:
                sql = f"SELECT {name.swapcase()} AS v FROM {read(paths, union_by_name='true')} ORDER BY k"
                assert rows(session.sql(sql))["v"].to_pylist() == values, (names, name)


def test_every_three_files_with_such_names(session, tmp_path):
    """One file with both names decides for all, also for those before it."""
    kinds = {"a": pa.int64(), "A": pa.float32()}
    sets = [(), ("a",), ("A",), ("a", "A"), ("A", "a")]
    written = {(file, own): write(tmp_path, **{f"{file}_{number}": {"k": [file], **{name: pa.array([10 * file + (name == "A")], kinds[name]) for name in own}}})[0]
               for file in range(3) for number, own in enumerate(sets)}
    for names in itertools.product(sets, repeat=3):
        paths = [written[file, own] for file, own in enumerate(names)]
        apart = any(len(own) == 2 for own in names)
        found = [*dict.fromkeys(name for own in names for name in own)][:2 if apart else 1]
        cells = {name: [10 * file + (own[0] if own and not apart else name).isupper() if (name in own if apart else own) else None for file, own in enumerate(names)] for name in found}
        result = rows(session.scan_parquet(paths, union_by_name=True).sort("k"))
        assert result.schema.names == ["k", *found] and result.to_pydict() == {"k": [0, 1, 2], **cells}, names
        for name in found:
            assert rows(session.scan_parquet(paths, columns=["k", name], union_by_name=True).sort("k")).to_pydict() == {"k": [0, 1, 2], name: cells[name]}, (names, name)
        # The same files in another order give the same columns and rows. Only one column for both names is called as in the first file.
        spelled = str if apart else str.lower
        for order in itertools.permutations(paths):
            again = rows(session.scan_parquet(list(order), union_by_name=True).sort("k")).to_pydict()
            assert {spelled(name): column for name, column in again.items() if name != "k"} == {spelled(name): column for name, column in cells.items()} and again["k"] == [0, 1, 2], (names, order)
        # Without the option, a query can read what all files have.
        if apart and all(name in own for own in names for name in found[:1]):
            assert rows(session.scan_parquet(paths, columns=["k", found[0]]).sort("k")).to_pydict() == {"k": [0, 1, 2], found[0]: cells[found[0]]}, names


@pytest.mark.parametrize("form", ["dictionary", "plain", "delta"])
def test_a_number_never_changes(session, tmp_path, form):
    """2^53 + 1 is no DOUBLE. DuckDB and ClickHouse return 2^53."""
    for number, value in enumerate((EDGE + 1, -EDGE - 1, 2**63 - 1)):
        a, b = tmp_path / f"a{number}.parquet", tmp_path / f"b{number}.parquet"
        pq.write_table(pa.table({"g": [1, 1, 2, 2], "x": [5, 6, value, None]}), a, row_group_size=2, **FORMS[form])
        pq.write_table(pa.table({"g": [3], "x": [0.5]}), b)
        # Rounded, the number would be this one, and a condition would leave out its row group or its page without a word.
        rounded = f"{value - 1 if value > 0 else value + 1}::DOUBLE"
        beyond = f"x {'>' if value > 0 else '<'} {rounded}" if abs(value) < 2**60 else f"x > {2**63 - 2048}::DOUBLE"
        paged = tmp_path / f"c{number}.parquet"
        pq.write_table(pa.table({"g": [1, 1, 2, 2], "x": [5, 6, value, None]}), paged, write_page_index=True, write_batch_size=2, data_page_size=1, **FORMS[form])
        for path in (a, paged):
            with pytest.raises(ValueError, match="does not hold exactly"):
                rows(session.sql(f"SELECT count(*) FROM {read([path, b], union_by_name='true')} WHERE {beyond}"))
        source = read([a, b], union_by_name="true")
        for query in ("SELECT x", "SELECT min(x)", "SELECT max(x)", "SELECT count(DISTINCT x)", f"SELECT x FROM {source} WHERE x = {value}"):
            with pytest.raises(ValueError, match="has an integer in file .*a.*that float64, its type in other files, does not hold exactly"):
                rows(session.sql(query if "FROM" in query else f"{query} FROM {source}"))
        # The row groups that a query does not read do not matter.
        assert rows(session.sql(f"SELECT x FROM {source} WHERE g <> 2")).column("x").to_pylist() == [5.0, 6.0, 0.5]
        assert rows(session.sql(f"SELECT count(*) AS n, count(x) AS c FROM {source}")).to_pylist() == [{"n": 5, "c": 4}]


def test_a_time_that_does_not_fit(session, tmp_path):
    paths = write(tmp_path, a={"x": pa.array([dt.datetime(1, 1, 1)], pa.timestamp("us"))}, b={"x": pa.array([1], pa.timestamp("ns"))})
    with pytest.raises(ValueError, match=r"a time outside of the range of its type timestamp\(ns\), in file .*a.parquet"):
        rows(session.scan_parquet(paths, union_by_name=True))


def test_conditions_skip_row_groups_and_files(session, tmp_path):
    a, b, c = (tmp_path / f"{name}.parquet" for name in "abc")
    pq.write_table(pa.table({"x": pa.array(range(100), pa.int32()), "y": range(100)}), a, row_group_size=25)
    pq.write_table(pa.table({"x": [value + 0.5 for value in range(100, 200)], "y": range(100, 200)}), b, row_group_size=25)
    pq.write_table(pa.table({"y": range(200, 300)}), c, row_group_size=25)
    source = read([a, b, c], union_by_name="true")
    # The file without the column has no row for a condition on it. NaN is greater than every number, and the second file does not
    # say that it has none. Integers are never NaN.
    for condition, groups, count in (("x BETWEEN 30 AND 40", 1, 11), ("x > 190", 4, 10), ("x < 30", 2, 30), ("x IS NULL", 4, 100), ("y = 260", 1, 1), ("x > 90 AND y < 110", 2, 19)):
        result = session.sql(f"SELECT x, y FROM {source} WHERE {condition}").collect(profile=True)
        scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
        assert (pa.table(result).num_rows, scan["row_groups_total"] - scan["row_groups_pruned"]) == (count, groups), condition


def test_nested_columns(session, tmp_path):
    one, other = pa.list_(pa.field("element", pa.string())), pa.large_list(pa.field("item", pa.large_string()))
    paths = write(tmp_path, a={"k": [1], "l": pa.array([["a", None]], one), "s": [{"a": 1}]}, b={"k": [2.5], "l": pa.array([["b"]], other), "s": [{"a": 1.5}]})
    result = rows(session.sql(f"SELECT * EXCLUDE (s) FROM {read(paths, union_by_name='true')}"))
    assert result.to_pylist() == [{"k": 1.0, "l": ["a", None]}, {"k": 2.5, "l": ["b"]}]
    with pytest.raises(ValueError, match="cannot read the column 's'.*struct<a: int64>.*struct<a: float64>.*Read these files apart"):
        session.sql(f"SELECT s FROM {read(paths, union_by_name='true')}")


def test_a_struct_whose_first_field_has_no_values(session, tmp_path):
    """That field is empty, and not the struct."""
    empty, full = pa.struct([("a", pa.null()), ("b", pa.int64())]), pa.struct([("a", pa.int64()), ("b", pa.int64())])
    paths = write(tmp_path, a={"k": [1], "s": pa.array([{"a": None, "b": 1}], empty)}, b={"k": [2], "s": pa.array([{"a": 5, "b": 2}], full)})
    for options in ({}, {"union_by_name": "true"}):
        assert rows(session.sql(f"SELECT sum(k) AS k, count(*) AS n FROM {read(paths, **options)}")).to_pylist() == [{"k": 3, "n": 2}]
        with pytest.raises(ValueError, match="cannot read the column 's' of these Parquet files together"):
            session.sql(f"SELECT s FROM {read(paths, **options)}")


def test_columns_that_no_query_could_read_before(session, tmp_path):
    """A type that Quixote does not have is named, together with its file."""
    paths = write(tmp_path, a={"k": [1], "x": [1]}, b={"k": [2.0], "x": pa.array([1], pa.decimal256(50, 0))})
    assert rows(session.sql(f"SELECT sum(k) AS s FROM {read(paths, union_by_name='true')}")).to_pylist() == [{"s": 3.0}]
    with pytest.raises(NotImplementedError, match="cannot read the Parquet column 'x'.*b.parquet"):
        session.sql(f"SELECT x FROM {read(paths, union_by_name='true')}")


def test_options(session, tmp_path):
    paths = write(tmp_path, a={"x": [1]}, b={"x": [2]})
    # Files without a difference are the same with the option, and it can stand beside the other one.
    for option in ("union_by_name => true", "union_by_name = true, binary_as_string => false", "UNION_BY_NAME := false"):
        assert rows(session.sql(f"SELECT x FROM read_parquet('{tmp_path}/*.parquet', {option})")).column("x").to_pylist() == [1, 2]
    assert rows(session.scan_parquet(paths[0], union_by_name=True)).column("x").to_pylist() == [1]
    for option, text in (("union_by_name => 1", "union_by_name is TRUE or FALSE"), ("union_by_name => true, union_by_name => true", "'union_by_name' twice"), ("by_name => true", "only: binary_as_string, filename, hive_partitioning, union_by_name")):
        with pytest.raises(ValueError, match=text):
            session.sql(f"SELECT x FROM read_parquet('{paths[0]}', {option})")


def test_a_view_keeps_the_option(session, tmp_path):
    write(tmp_path, a={"x": [1]}, b={"x": [2.5], "y": ["new"]})
    session.execute(f"CREATE OR REPLACE VIEW v AS SELECT * FROM read_parquet('{tmp_path}/*.parquet', union_by_name => true)")
    assert rows(session.sql("SELECT * FROM v ORDER BY x")).to_pylist() == [{"x": 1.0, "y": None}, {"x": 2.5, "y": "new"}]
    session.execute("CREATE OR REPLACE TABLE copy AS SELECT * FROM v")
    assert rows(session.sql("SELECT sum(x) AS s, count(y) AS n FROM copy")).to_pylist() == [{"s": 3.5, "n": 1}]
