"""Rows appended with adbc_ingest take the schema of the table: only names, kinds of values and real nulls count."""
import pyarrow as pa
import pytest

adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
import quixote.adbc as qadbc  # noqa: E402

I64 = pa.int64()


@pytest.fixture
def cur():
    with qadbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as conn, conn.cursor() as cursor:
        yield cursor


def table(typ, values, *, nullable=True, field=None, schema=None):
    column = pa.field("v", typ, nullable=nullable, metadata=field)
    return pa.table({"v": pa.array(values, typ)}, schema=pa.schema([column], metadata=schema))


def stored(cur):
    cur.execute("SELECT v FROM t")
    return cur.fetch_arrow_table()


REQUIRED_ITEM = pa.list_(pa.field("item", I64, nullable=False))
REQUIRED_X = pa.struct([pa.field("x", I64, nullable=False), pa.field("y", pa.string())])
OPTIONAL_X = pa.struct([pa.field("x", I64), pa.field("y", pa.string())])
ROWS = [{"x": 1, "y": "a"}, {"x": 2, "y": None}]


@pytest.mark.parametrize("first, second", [
    (table(I64, [1, None]), table(I64, [2, 3], nullable=False)),
    (table(I64, [1], nullable=False), table(I64, [2, 3])),
    (table(I64, [1]), table(I64, [2], field={"unit": "m"})),
    (table(I64, [1], field={"unit": "m"}), table(I64, [2])),
    (table(I64, [1]), table(I64, [2], schema={"pandas": "{}"})),
    (table(I64, [1], schema={"pandas": "{}"}), table(I64, [2])),
    (table(pa.list_(I64), [[1, None], None]), table(REQUIRED_ITEM, [[2], [], [3, 4]])),
    (table(REQUIRED_ITEM, [[1]]), table(pa.list_(I64), [[2], None, [3, 4]])),
    (table(pa.list_(I64), [[1]]), table(pa.list_(pa.field("element", I64)), [[2, None]])),
    (table(OPTIONAL_X, ROWS), table(REQUIRED_X, [*ROWS, None])),
    (table(REQUIRED_X, ROWS), table(OPTIONAL_X, [None, *ROWS])),
    (table(pa.list_(OPTIONAL_X), [ROWS]), table(pa.list_(REQUIRED_X), [None, ROWS, []])),
    (table(pa.map_(pa.string(), I64), [[("a", None)]]),
     table(pa.map_(pa.string(), pa.field("value", I64, nullable=False)), [[("b", 2)], []])),
], ids=["required", "optional", "field-metadata", "no-field-metadata", "schema-metadata", "no-schema-metadata",
        "required-item", "optional-item", "item-name", "required-member", "optional-member", "list-of-structs", "map"])
def test_null_rules_and_metadata_come_from_the_table(cur, first, second):
    cur.adbc_ingest("t", first, mode="create")
    before = stored(cur).schema
    # A slice has rows that do not begin at the first bit of a validity bitmap.
    for part, mode in ((second, "append"), (second.slice(1), "create_append")):
        cur.adbc_ingest("t", part, mode=mode)
    result = stored(cur)
    assert result.schema.equals(before, check_metadata=True)
    want = [first, second, second.slice(1)]
    assert result["v"].to_pylist() == [value for part in want for value in part["v"].to_pylist()]


@pytest.mark.parametrize("first, second", [
    (table(I64, [1], nullable=False), table(I64, [2, None])),
    (table(REQUIRED_ITEM, [[1]]), table(pa.list_(I64), [[2], [3, None]])),
    (table(REQUIRED_X, ROWS), table(OPTIONAL_X, [None, {"x": None, "y": "b"}])),
], ids=["column", "item", "member"])
def test_a_null_where_the_table_allows_none_is_refused(cur, first, second):
    cur.adbc_ingest("t", first, mode="create")
    with pytest.raises(adbc_dbapi.Error, match="ingest into t: non-nullable field contains nulls"):
        cur.adbc_ingest("t", second, mode="append")
    assert stored(cur)["v"].to_pylist() == first["v"].to_pylist()
    # The rows before the null are fine by themselves.
    cur.adbc_ingest("t", second.slice(0, 1), mode="append")
    assert stored(cur).num_rows == first.num_rows + 1


TEXTS = ["a", None, "", "Grüße", "a text that is longer than the others", None, "b", "c", "d", "e"]
LISTS = [["x", None], None, [], ["y"], ["zz", "", "z"], [None], ["a"], None, ["b", "c"], []]
MAPS = [[("b", "1"), ("a", None)], None, [], [("c", "")], *[[("k", "v")]] * 6]


def struct_of(text, texts):
    return pa.struct([pa.field("n", I64), pa.field("s", text), pa.field("l", texts)])


STRUCTS = [None if i == 3 else {"n": i, "s": s, "l": l} for i, (s, l) in enumerate(zip(TEXTS, LISTS, strict=True))]
SMALL_STRUCT = struct_of(pa.string(), pa.list_(pa.string()))
LARGE_STRUCT = struct_of(pa.large_string(), pa.large_list(pa.large_string()))


# Polars, for example, calls every text and every list large.
@pytest.mark.parametrize("one, other, values", [
    (pa.string(), pa.large_string(), TEXTS),
    (pa.binary(), pa.large_binary(), [None if v is None else v.encode() for v in TEXTS]),
    (pa.list_(pa.string()), pa.large_list(pa.string()), LISTS),
    (pa.list_(pa.string()), pa.list_(pa.field("element", pa.large_string())), LISTS),
    (pa.list_(pa.string()), pa.large_list(pa.large_string()), LISTS),
    (SMALL_STRUCT, LARGE_STRUCT, STRUCTS),
    (pa.list_(SMALL_STRUCT), pa.large_list(LARGE_STRUCT), [STRUCTS[:4], None, [], STRUCTS[4:], [None], *[STRUCTS[:1]] * 5]),
    (pa.map_(pa.string(), pa.string()), pa.map_(pa.large_string(), pa.large_string()), MAPS),
], ids=["text", "bytes", "list", "text-in-list", "both", "struct", "list-of-structs", "map"])
@pytest.mark.parametrize("turned", [False, True], ids=["to-first", "to-second"])
def test_the_table_keeps_its_offsets(cur, one, other, values, turned):
    typ, sent = (other, one) if turned else (one, other)
    first, second = table(typ, values), table(sent, values)
    cur.adbc_ingest("t", first, mode="create")
    want = list(values)
    # Slices begin in the middle of a byte of the validity bitmap, behind a whole one, and without any row.
    for part, mode in ((second, "append"), (second.slice(3, 4), "create_append"), (second.slice(9), "append"),
                       (second.slice(5, 0), "append"), (pa.concat_tables([second.slice(1, 2), second.slice(2)]), "append")):
        assert cur.adbc_ingest("t", part, mode=mode) == part.num_rows
        want += part["v"].to_pylist()
    result = stored(cur)
    assert result.schema.field("v").type.equals(typ, check_metadata=True)
    result.validate(full=True)
    assert result["v"].to_pylist() == want


def test_rows_of_other_offsets_are_a_table_of_their_own_memory(cur):
    """So many rows are not copied together with those before them."""
    values = [None if i % 7 == 0 else f"text {i}" for i in range(100_000)]
    cur.adbc_ingest("t", table(pa.string(), values), mode="create")
    sent = table(pa.large_string(), values)
    cur.adbc_ingest("t", sent.slice(12_345), mode="append")
    del sent
    cur.execute("SELECT count(*), count(v), count(DISTINCT v), max(v) FROM t")
    rest = values[12_345:]
    assert cur.fetchone() == (100_000 + len(rest), sum(v is not None for v in values + rest),
                              len(set(values) - {None}), max(v for v in values if v))


def test_sorted_keys_are_a_promise_of_the_table(cur):
    plain, ordered = (pa.map_(pa.string(), I64, keys_sorted=keys) for keys in (False, True))
    rows = [[("a", 1), ("b", 2)], None]
    cur.adbc_ingest("t", table(plain, rows), mode="create")
    cur.adbc_ingest("t", table(ordered, rows), mode="append")
    assert stored(cur)["v"].to_pylist() == rows * 2
    cur.adbc_ingest("t", table(ordered, rows), mode="replace")
    with pytest.raises(adbc_dbapi.Error, match="ingest data does not match the schema of t"):
        cur.adbc_ingest("t", table(plain, rows), mode="append")


def test_a_null_among_other_offsets_is_refused(cur):
    strict = pa.list_(pa.field("item", pa.string(), nullable=False))
    cur.adbc_ingest("t", table(strict, [["a"]]), mode="create")
    with pytest.raises(adbc_dbapi.Error, match="ingest into t: non-nullable field contains nulls"):
        cur.adbc_ingest("t", table(pa.large_list(pa.large_string()), [["b"], ["c", None]]), mode="append")
    cur.adbc_ingest("t", table(pa.large_list(pa.large_string()), [["b"]]), mode="append")
    assert stored(cur)["v"].to_pylist() == [["a"], ["b"]]


@pytest.mark.parametrize("second", [
    table(pa.int32(), [2]),
    table(I64, [2]).rename_columns(["w"]),
    table(I64, [2]).append_column("w", pa.array([1])),
], ids=["type", "name", "count"])
def test_other_columns_are_refused(cur, second):
    cur.adbc_ingest("t", table(I64, [1]), mode="create")
    with pytest.raises(adbc_dbapi.Error) as raised:
        cur.adbc_ingest("t", second, mode="append")
    assert raised.value.status_code.name == "ALREADY_EXISTS"


@pytest.mark.parametrize("first, second", [
    (table(pa.string(), ["1"]), table(pa.large_binary(), [b"1"])),
    (table(pa.list_(I64), [[1]]), table(pa.large_list(pa.int32()), [[1]])),
    (table(I64, [1]), table(pa.duration("s"), [1])),
    (table(pa.duration("s"), [1]), table(I64, [1])),
    (table(pa.list_(I64), [[1]]), table(pa.large_list(pa.duration("s")), [[1]])),
], ids=["text-and-bytes", "other-items", "number-and-duration", "duration-and-number", "durations-in-list"])
def test_other_kinds_of_values_are_refused(cur, first, second):
    cur.adbc_ingest("t", first, mode="create")
    with pytest.raises(adbc_dbapi.Error, match="ingest data does not match the schema of t") as raised:
        cur.adbc_ingest("t", second, mode="append")
    assert raised.value.status_code.name == "ALREADY_EXISTS"


def test_a_member_with_another_name_is_refused(cur):
    cur.adbc_ingest("t", table(OPTIONAL_X, ROWS), mode="create")
    other = pa.struct([pa.field("z", I64), pa.field("y", pa.string())])
    with pytest.raises(adbc_dbapi.Error) as raised:
        cur.adbc_ingest("t", table(other, [{"z": 1, "y": "a"}]), mode="append")
    assert raised.value.status_code.name == "ALREADY_EXISTS"


def test_columns_of_create_table(cur):
    cur.execute("CREATE TABLE t (v BIGINT NOT NULL)")
    cur.adbc_ingest("t", table(I64, [1, 2], schema={"pandas": "{}"}), mode="append")
    cur.execute("INSERT INTO t VALUES (3)")
    assert stored(cur)["v"].to_pylist() == [1, 2, 3]
