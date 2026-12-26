"""Values between Arrow and Sancho.

Inside, an instant, a duration and a time of day are whole nanoseconds, and a date is a
number of days since 1970-01-01. Both backends use the same form.
"""
from __future__ import annotations

import datetime
from decimal import Context, Decimal

import pyarrow as pa
import pyarrow.compute as pc

from .core import Checked, TableInfo, Type
from .zones import FIRST_DAY, LAST_DAY, day_of


class RunError(Exception):
    """A program that cannot go on: an error of section 6.6, or data that do not fit an input."""


class Unsupported(Exception):
    """A program that is right, but that Quixote cannot run yet. The interpreter can."""

    def __str__(self) -> str:
        return f"Quixote cannot run this yet: {self.args[0]}"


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
    if kind.name == "decimal" and pa.types.is_integer(array.type):
        array = array.cast(pa.decimal128(38, 0))  # Arrow asks for room for every int, and not only for those that are there.
    try:
        array = array.cast(arrow_type(kind))
    except pa.ArrowInvalid as error:
        raise RunError(f"the data have a value that does not fit {kind}: {error}") from None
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


def given_values(program: Checked, given: dict[str, object] | None) -> dict[str, object]:
    """The values that the caller gives for parameters, in the inside form."""
    given = given or {}
    for name in given:
        if name not in program.parameters:
            raise RunError(f"the program has no parameter {name!r}")
    for name, (_, default) in program.parameters.items():
        if name not in given and default is None:
            raise RunError(f"the parameter {name} has no value")
    return {name: given_value(name, program.parameters[name][0], value) for name, value in given.items()}


def given_value(name: str, kind: Type, value: object) -> object:
    if value is None and kind.optional:
        return None
    whole = isinstance(value, int) and not isinstance(value, bool)
    found = None
    if kind.name in ("bool", "text"):
        found = value if isinstance(value, bool if kind.name == "bool" else str) else None
    elif kind.name == "int" and whole:
        found = value
    elif kind.name == "float" and (whole or isinstance(value, float)):
        found = float(value)
    elif kind.name == "decimal" and (whole or isinstance(value, Decimal) and value.is_finite()):
        found = Decimal(value)
        room = found.copy_abs() < 10 ** (kind.precision - kind.scale)
        found = found if room and found == found.quantize(Decimal(1).scaleb(-kind.scale), context=Context(prec=100)) else None
    elif kind.name == "date" and isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
        found = day_of(value)
    elif kind.name == "instant" and isinstance(value, datetime.datetime) and value.tzinfo is not None:
        found = nanoseconds(value - datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc))
    elif kind.name == "duration" and isinstance(value, datetime.timedelta):
        found = nanoseconds(value)
    elif kind.name == "time_of_day" and isinstance(value, datetime.time) and value.tzinfo is None:
        found = nanoseconds(datetime.datetime.combine(datetime.date.min, value) - datetime.datetime.min)
    if found is None or kind.name in ("int", "instant", "duration") and not -2**63 <= found < 2**63:
        raise RunError(f"the parameter {name} is {kind}, and {value!r} is none")
    return found


def nanoseconds(length: datetime.timedelta) -> int:
    return length // datetime.timedelta(microseconds=1) * 1000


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
