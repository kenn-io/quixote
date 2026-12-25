"""Rows appended with adbc_ingest take the schema of the table: only names, types and real nulls count."""
import threading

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


def test_a_table_replaced_during_the_append():
    # One connection makes the column required or optional again and again. Rows without nulls fit both.
    kinds = [table(I64, [0], nullable=nullable) for nullable in (True, False)]
    with qadbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as conn:
        with conn.cursor() as cursor:
            cursor.adbc_ingest("t", kinds[0], mode="create")
        done = threading.Event()
        failures = []

        def replace():
            try:
                with conn.adbc_clone() as other, other.cursor() as cursor:
                    for i in range(200):
                        cursor.adbc_ingest("t", kinds[i % 2], mode="replace")
            except Exception as error:  # noqa: BLE001
                failures.append(error)
            finally:
                done.set()

        thread = threading.Thread(target=replace)
        thread.start()
        with conn.cursor() as cursor:
            while not done.is_set():
                cursor.adbc_ingest("t", kinds[0], mode="append")
        thread.join()
        assert not failures
