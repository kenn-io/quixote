"""Values between Arrow and Sancho.

Inside, an instant, a duration and a time of day are whole nanoseconds, and a date is a
number of days since 1970-01-01. Both backends use the same form.
"""
from __future__ import annotations

import pyarrow as pa
import pyarrow.compute as pc

from .core import TableInfo, Type
from .zones import FIRST_DAY, LAST_DAY


class RunError(Exception):
    """A program that cannot go on: an error of section 6.6, or data that do not fit an input."""


OUTSIDE = {"bool": pa.bool_(), "int": pa.int64(), "float": pa.float64(), "text": pa.string(), "date": pa.date32(),
           "instant": pa.timestamp("ns", "UTC"), "duration": pa.duration("ns"), "time_of_day": pa.time64("ns")}
INSIDE = {**OUTSIDE, "instant": pa.int64(), "duration": pa.int64(), "time_of_day": pa.int64()}


def arrow_type(kind: Type, inside: bool = False) -> pa.DataType:
    if kind.name == "decimal":
        return pa.decimal128(kind.precision, kind.scale)
    return (INSIDE if inside else OUTSIDE)[kind.name]


def fits(have: pa.DataType, want: Type) -> bool:
    """Whether a column of the source holds values of this type, so that a cast loses nothing."""
    t = pa.types
    if t.is_dictionary(have):
        have = have.value_type
    return {
        "bool": t.is_boolean(have), "int": t.is_integer(have) and have != pa.uint64(),
        "float": t.is_floating(have) or t.is_integer(have), "text": t.is_string(have) or t.is_large_string(have) or t.is_string_view(have),
        "date": t.is_date32(have), "instant": t.is_timestamp(have) and have.tz is not None, "duration": t.is_duration(have),
        "time_of_day": t.is_time(have),
        "decimal": t.is_integer(have) or t.is_decimal(have) and have.scale <= want.scale and have.precision - have.scale <= want.precision - want.scale,
    }[want.name]


def check_schema(table: TableInfo, schema: pa.Schema) -> None:
    """Whether the data of an input have its columns, with types that fit."""
    for column in table.columns.values():
        index = schema.get_field_index(column.name)
        if index < 0:
            raise RunError(f"the data for {table.name} have no column {column.name!r}; they have {', '.join(schema.names)}")
        have = schema.field(index).type
        if not fits(have, column.type.base):
            hint = "; an instant needs a time zone, such as UTC" if column.type.name == "instant" and pa.types.is_timestamp(have) else ""
            raise RunError(f"{table.name}.{column.name} is {column.type.base}, and the data have {have}{hint}")


def to_inside(array: pa.ChunkedArray, kind: Type) -> pa.ChunkedArray:
    if pa.types.is_dictionary(array.type):
        array = pc.cast(array, array.type.value_type)
    array = array.cast(arrow_type(kind))
    return array.cast(pa.int64()) if kind.name in ("instant", "duration", "time_of_day") else array


def to_outside(table: TableInfo, data: pa.Table) -> pa.Table:
    columns, fields = [], []
    for name in table.result:
        kind = table.columns[name].type
        column = data.column(name)
        if kind.name in ("instant", "duration", "time_of_day"):
            column = column.cast(pa.int64())
        columns.append(column.cast(arrow_type(kind)))
        fields.append(pa.field(name, arrow_type(kind), kind.optional))
    return pa.table(columns, schema=pa.schema(fields))


def check_dates(table: TableInfo, name: str, first: int | None, last: int | None) -> None:
    """Arrow has room for more dates than the language has."""
    if first is not None and (first < FIRST_DAY or last > LAST_DAY):
        raise RunError(f"{table.name}.{name} has a date that is not between the years 1 and 9999")


def rows_of(table: TableInfo, data: pa.Table) -> list[dict]:
    """The rows of an input as Python values in the inside form."""
    check_schema(table, data.schema)
    columns = {}
    for column in table.columns.values():
        array = to_inside(data.column(column.name), column.type.base)
        if column.type.name == "date":
            array = array.cast(pa.int32())
            check_dates(table, column.name, *pc.min_max(array).as_py().values())
        if not column.type.optional and array.null_count:
            raise RunError(f"{table.name}.{column.name} has missing values, and its type {column.type} allows none; write `{column.type}?`")
        columns[column.name] = array.to_pylist()
    return [dict(zip(columns, values)) for values in zip(*columns.values())]


def table_of(table: TableInfo, rows: list[dict]) -> pa.Table:
    """Rows in the inside form as an Arrow table."""
    columns, fields = [], []
    for name in table.result:
        kind = table.columns[name].type
        values = [row[name] for row in rows]
        inside = pa.int32() if kind.name == "date" else arrow_type(kind, inside=True)
        columns.append(pa.array(values, inside).cast(arrow_type(kind)))
        fields.append(pa.field(name, arrow_type(kind), kind.optional))
    return pa.table(columns, schema=pa.schema(fields))
