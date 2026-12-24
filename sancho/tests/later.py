"""Data that agree with others through a moment, and what must then agree in the results (section 7.5)."""
from __future__ import annotations

import random

import pyarrow as pa

from sancho.core import Checked, TableInfo
from sancho.zones import zone


def moments(table: TableInfo, data: pa.Table) -> list[int]:
    """When each row of a table is known, in nanoseconds."""
    column = data.column(table.time)
    if table.clock.name == "date":
        rules = zone(table.clock.zone)
        return [rules.end(day) + table.delay for day in column.cast(pa.int32()).to_pylist()]
    return [time + table.delay for time in column.cast(pa.timestamp("ns", "UTC")).cast(pa.int64()).to_pylist()]


def changed_after(program: Checked, data: dict[str, pa.Table], moment: int, pick: random.Random) -> dict[str, pa.Table]:
    """The same data through `moment`, and others after it: some rows are gone, some have other values, some come twice."""
    result = {}
    for table in program.inputs:
        rows = data[table.name]
        if table.status != "timed" or not rows.num_rows:
            result[table.name] = rows
            continue
        roles = {*table.series, *(name for name, _ in table.order), *(table.key or [])}
        made = []
        for row, known in zip(rows.to_pylist(), moments(table, rows)):
            if known <= moment:
                made.append(row)
                continue
            if pick.random() < .3:
                continue
            for name, value in row.items():
                if name not in roles and isinstance(value, (int, float)) and not isinstance(value, bool):
                    row[name] = value * pick.randrange(1, 4)
            made += [row] * (1 + (not table.key and pick.random() < .3))
        result[table.name] = pa.Table.from_pylist(made, rows.schema)
    return result


def known_rows(table: TableInfo, result: pa.Table, moment: int) -> list[dict]:
    """The rows that are known at the moment, without the columns that are marked `hindsight`."""
    visible = [name for name in table.result if not table.columns[name].marked]
    return [row for row, known in zip(result.select(visible).to_pylist(), moments(table, result)) if known <= moment]


def some_moment(program: Checked, data: dict[str, pa.Table], pick: random.Random) -> int | None:
    times = sorted(time for table in program.inputs if table.status == "timed" and table.name in data for time in moments(table, data[table.name]))
    return pick.choice(times[len(times) // 5:]) if times else None


__all__ = ["changed_after", "known_rows", "moments", "some_moment"]
