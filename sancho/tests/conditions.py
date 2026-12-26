"""The conditions under which a program runs: the session of the caller, and the form in which the data come. None of them may
change a row. The matrix draws them at random for each program, so a fault that needs one of them needs no test of its own."""
from __future__ import annotations

import atexit
import functools
import os
import random
import shutil
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

import quixote as qe
from sancho import source_of
from sancho.core import Checked

THREADS = [1, 2, 8]


@functools.cache
def folder() -> str:
    path = os.path.realpath(tempfile.mkdtemp(prefix="sancho-"))
    atexit.register(shutil.rmtree, path, ignore_errors=True)
    return path


@functools.cache
def runtime(threads: int, limit: int | None = None) -> qe.Runtime:
    """With a limit in bytes whatever needs more of them goes to disk."""
    return qe.Runtime(cpu_threads=threads) if limit is None else qe.Runtime(cpu_threads=threads, memory_limit=4 * limit, spill_directory=folder())


# The form of a table: the same rows in other buffers

def sliced(pick: random.Random, data: pa.Table) -> pa.Table:
    """A part of a larger table, so that its buffers begin before its first row."""
    before, after = pick.randrange(1, 9), pick.randrange(4)
    if not len(data):
        return data
    rows = [pick.randrange(len(data)) for _ in range(before)] + list(range(len(data))) + [pick.randrange(len(data)) for _ in range(after)]
    return data.take(pa.array(rows)).combine_chunks().slice(before, len(data))


def cut_up(pick: random.Random, data: pa.Table) -> pa.Table:
    """Many small batches, and some without rows."""
    parts, at = [data.slice(0, 0)] * pick.randrange(3), 0
    while at < len(data):
        size = pick.choice([0, 1, 1, 2, 3, max(1, len(data) // 3)])
        parts.append(data.slice(at, size))
        at += size
    return pa.concat_tables([*parts, data.slice(0, 0)])


def by_dictionary(pick: random.Random, data: pa.Table) -> pa.Table:
    """Some columns as places in a dictionary. A missing value can be in the places, or in the dictionary."""
    for at, name in enumerate(data.column_names):
        column = data[name].combine_chunks()
        if pick.random() < .5 or name.startswith("unread"):
            continue
        values = column.cast(pa.int64()) if pa.types.is_temporal(column.type) and not pa.types.is_date32(column.type) else column
        values = values.to_pylist()
        kinds = list(dict.fromkeys(map(repr, values)))
        pick.shuffle(kinds)
        first = {repr(value): place for place, value in reversed(list(enumerate(values)))}  # NaN is a value like the others here.
        inside = pick.random() < .5
        places = [None if value is None and not inside else kinds.index(repr(value)) for value in values]
        dictionary = column.take(pa.array([first[kind] for kind in kinds], pa.int64()))
        data = data.set_column(at, name, pa.DictionaryArray.from_arrays(pa.array(places, pick.choice([pa.int8(), pa.int32()])), dictionary))
    return data


def with_more(pick: random.Random, data: pa.Table) -> pa.Table:
    """Its columns in another order, between some that no program reads."""
    names = [*data.column_names, "unread 1", "unread 2"]
    data = data.append_column("unread 1", pa.nulls(len(data), pa.string())).append_column("unread 2", pa.array([[1, 2]] * len(data), pa.list_(pa.int64())))
    pick.shuffle(names)
    return data.select(names)


def formed(pick: random.Random, data: pa.Table) -> pa.Table:
    for change in (with_more, by_dictionary, sliced, cut_up):
        if pick.random() < .4:
            data = change(pick, data)
    return data


# What the caller gives

def as_files(pick: random.Random, name: str, data: pa.Table) -> list[str]:
    for at, field in enumerate(data.schema):  # PyArrow writes only dictionaries of texts, and none with a missing value inside.
        if pa.types.is_dictionary(field.type) and (field.type.value_type != pa.string() or any(chunk.dictionary.null_count for chunk in data[at].chunks)):
            data = data.set_column(at, field.name, data[at].cast(field.type.value_type))
    cut = pick.randrange(len(data) + 1)
    parts = [data] if pick.random() < .5 else [data.slice(0, cut), data.slice(cut)]
    paths = [os.path.join(folder(), f"{name}-{pick.getrandbits(60)}-{n}.parquet") for n in range(len(parts))]
    for path, part in zip(paths, parts):
        pq.write_table(part, path, row_group_size=pick.choice([1, 2, 1000]))
    return paths


def drawn(pick: random.Random, checked: Checked, data: dict[str, pa.Table]) -> tuple[dict[str, object], qe.Session | None, str]:
    """The sources and the session for a program, and what they are in words."""
    session, words, made = None, [], {}
    if pick.random() < .7:
        threads, limit = pick.choice(THREADS), pick.choice([None, 16 << 20])
        session = qe.Session(runtime(threads, limit), **({"query_memory_limit": limit} if limit else {}))
        words.append(f"a session with {threads} threads" + (" and a folder" if limit else ""))
    for table in checked.inputs:
        if table.name not in data:
            continue
        rows, types = formed(pick, data[table.name]), {column.type.name for column in table.columns.values()}
        way = pick.choice(["table", "table", "reader", "batches", *(["files"] if "time_of_day" not in types else []),  # The README names this limit.
                           *(["registered", "registered", "stream"] if session and "duration" not in types else [])])  # The engine has no durations.
        if way == "files":
            rows = as_files(pick, table.name, rows)
        elif way == "reader":
            rows = rows.to_reader()
        elif way == "batches":
            rows = rows.to_batches() or rows
        elif way == "registered":
            key = table.key if table.key and pick.random() < .5 else None
            session.register(f"given {table.name}", rows, primary_key=key)
            way = f"registered with the key {key}" if key else way
            rows = session.sql(f'FROM "given {table.name}"')
        elif way == "stream":
            rows = session.from_arrow(rows)
        made[table.name] = source_of(table.name, rows)
        words.append(f"{table.name} as {way}")
    return made, session, ", ".join(words)
