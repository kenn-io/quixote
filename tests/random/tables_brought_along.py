#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compares a table that a statement brings along (`tables=`, `from_arrow`) with the same table registered in the session.

    uv run --no-sync python tests/random/tables_brought_along.py --seed 7 --seconds 60

A registered table is converted once, as a whole. One that a statement brings along is read by all threads in parts, and each converts only the columns
and rows that it needs. Both have to give the same rows. The tables are those of PyArrow and Polars: columns of all types, dictionaries that have a NULL
or a value twice, string views, lists and records in one another, one chunk or many, also empty ones and some of one row, columns with chunks of different
lengths, and slices that begin somewhere in their buffers. Each statement sorts its rows, so the answers are compared row by row.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import sys

import numpy as np
import polars
import pyarrow as pa
from trial import Trial, Turn

import quixote as qe

WORDS = ["", "a", "red", "green", "a longer name of a color", "Zoë", "é" * 9, "exactly 12 b", "13 bytes long", "x" * 300, "a\x00b", "view "]
MICROSECONDS_OF_A_DAY = 86_400 * 10**6
SUMMED = {"int", "unsigned", "float", "decimal"}
NESTED = {"list", "record"}


def word(i: int) -> str:
    return WORDS[i % len(WORDS)] + (str(i // len(WORDS)) if i >= len(WORDS) else "")


class Columns:
    """Makes columns of random types."""

    def __init__(self, turn: Turn):
        self.turn, self.pick, self.numbers = turn, turn.pick, turn.numpy
        self.simple = {
            "int": lambda n: self.whole(-50, 50, n, [pa.int8(), pa.int16(), pa.int32(), pa.int64()]),
            "unsigned": lambda n: self.whole(0, 200, n, [pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()]),
            "large": lambda n: self.whole(-2**62, 2**62, n, [pa.int64()]),
            "float": lambda n: pa.array(self.numbers.integers(-1000, 1000, n) / 4, self.pick([pa.float32(), pa.float64()]), mask=self.nulls(n)),
            "bool": lambda n: pa.array(self.numbers.random(n) < 0.5, mask=self.nulls(n)),
            "decimal": lambda n: self.whole(-10**6, 10**6, n, [pa.int64()]).cast(pa.decimal128(20, 0)).cast(pa.decimal128(24, 2)),
            "date": lambda n: self.whole(-30_000, 30_000, n, [pa.int32()]).cast(pa.date32()),
            "moment": lambda n: self.whole(-10**9, 10**9, n, [pa.int64()]).cast(
                pa.timestamp(self.pick(["s", "ms", "us", "ns"]), self.pick([None, None, "UTC", "America/New_York"]))),
            "time": lambda n: self.whole(0, MICROSECONDS_OF_A_DAY, n, [pa.int64()]).cast(pa.time64("us")),
            "text": self.texts,
            "large text": lambda n: self.texts(n).cast(pa.large_string()),
            "view": lambda n: self.texts(n).cast(pa.string_view()),
            "binary": lambda n: self.texts(n).cast(pa.binary()),
            "dictionary": self.dictionary,
        }

    def nulls(self, n: int) -> np.ndarray | None:
        share = self.pick([0, 0, 0.1, 0.5, 1])
        return self.numbers.random(n) < share if share else None

    def whole(self, least: int, end: int, n: int, types: list[pa.DataType]) -> pa.Array:
        return pa.array(self.numbers.integers(least, end, n), self.pick(types), mask=self.nulls(n))

    def texts(self, n: int) -> pa.Array:
        different = self.pick([1, 3, 12, 500, 20_000])
        places = self.numbers.integers(0, different, n)
        if self.turn.chance(0.3):
            places.sort()
        return pa.array([word(i) for i in range(different)]).take(pa.array(places, mask=self.nulls(n)))

    def dictionary(self, n: int) -> pa.Array:
        size = self.pick([1, 3, 100])
        kind = self.pick([pa.string(), pa.string(), pa.large_string(), pa.string_view(), pa.int64()])
        values = [None if self.turn.chance(0.1) else i // 2 if pa.types.is_integer(kind) else word(i // self.pick([1, 2])) for i in range(size)]
        index = self.pick([pa.int8(), pa.int16(), pa.int32(), pa.int64(), pa.uint8(), pa.uint32()])
        return pa.DictionaryArray.from_arrays(pa.array(self.numbers.integers(0, size, n), index, mask=self.nulls(n)), pa.array(values, kind))

    def lists(self, n: int, depth: int) -> pa.Array:
        lengths = np.where(self.numbers.random(n) < 0.1, 0, self.numbers.integers(0, self.pick([2, 4, 9]), n))
        ends = np.concatenate([[0], np.cumsum(lengths)])
        kind, offsets = self.pick([(pa.ListArray, pa.int32()), (pa.LargeListArray, pa.int64())])
        nulls = self.nulls(n)
        return kind.from_arrays(pa.array(ends, offsets), self.column(int(ends[-1]), depth + 1)[1], mask=None if nulls is None else pa.array(nulls))

    def column(self, n: int, depth: int = 0) -> tuple[str, pa.Array]:
        """The name of the type in this script, and the column."""
        kind = self.pick([*self.simple, "dictionary", "view", "text"] + (["list", "record"] * 2 if depth == 0 else ["list"] if depth == 1 else []))
        if kind == "list":
            return kind, self.lists(n, depth)
        if kind == "record":
            nulls = self.nulls(n)
            fields = [self.column(n, depth + 1)[1] for _ in "ab"]
            return kind, pa.StructArray.from_arrays(fields, ["a", "b"], mask=None if nulls is None else pa.array(nulls))
        return kind, self.simple[kind](n)


def chunk_lengths(turn: Turn, n: int) -> list[int]:
    way = turn.pick(["one", "even", "uneven", "tiny", "around a part"])
    if way == "one" or not n:
        return [n]
    if way == "tiny":  # Many batches of one row, and then the rest.
        return [1] * min(n, 200) + [n - min(n, 200)]
    if way == "uneven":  # Some of them are empty.
        ends = sorted(turn.random.randrange(n + 1) for _ in range(turn.pick([1, 5, 40])))
        ends = [0, *(end for end in ends for _ in range(turn.pick([1, 1, 2]))), n]
        return [end - begin for begin, end in zip(ends, ends[1:])]
    # A thread reads up to 32,768 rows at once.
    length = turn.pick([32_767, 32_768, 32_769, 65_537]) if way == "around a part" else turn.pick([1000, 1024, 4096, 65_536])
    return [length] * (n // length) + [n % length, 0]


def in_chunks(turn: Turn, column: pa.Array, lengths: list[int]) -> pa.ChunkedArray:
    chunks, begin = [], 0
    for length in lengths:
        chunk = column.slice(begin, length)
        chunks.append(pa.concat_arrays([chunk]) if turn.chance(0.2) else chunk)  # Such a one begins at the start of its buffers.
        begin += length
    if pa.types.is_dictionary(column.type) and column.type.value_type != pa.string_view() and turn.chance(0.5):  # A dictionary for each chunk.
        chunks = [chunk.dictionary_decode().dictionary_encode() for chunk in chunks]
    return pa.chunked_array(chunks)


def make_table(turn: Turn, most_rows: int):
    n = min(most_rows, turn.pick([0, 1, 2, 63, 1000, 5000, 32_768, 32_769, 65_536, 70_000, 200_000]))
    before = turn.pick([0, 0, 1, 5, 13])  # Rows in the buffers that are not in the table.
    columns, kinds = Columns(turn), {}
    arrays = {"id": pa.array(np.arange(n + before) - before), "g": pa.array(np.arange(n + before) * 7919 % 97 % turn.pick([2, 5, 40]), pa.int32())}
    for i in range(turn.pick([1, 2, 4, 7])):
        kinds[f"c{i}"], arrays[f"c{i}"] = columns.column(n + before)
    shared, different = chunk_lengths(turn, n), turn.chance(0.35)
    table = pa.table({name: in_chunks(turn, array.slice(before), chunk_lengths(turn, n) if different else shared) for name, array in arrays.items()})
    how = f"{n} rows, {table['id'].num_chunks} chunks{', others in other columns' if different else ''}, {before} rows before them, {kinds}"
    if turn.chance(0.3):
        frame = polars.from_arrow(table, rechunk=turn.chance(0.3))
        return frame, kinds, n, f"{how}, Polars with {frame.n_chunks()} chunks"
    return table, kinds, n, how


def condition(turn: Turn, kinds: dict[str, str], n: int) -> str:
    column = turn.pick([*kinds, "id", "id", "id"])
    row = turn.pick([0, 32_768, 65_536, max(0, n - 3), turn.random.randrange(n + 1)])
    of_kind = {
        "int": ["> 40", "= 7"], "unsigned": ["< 5", "= 7"], "large": ["> 0"], "float": ["> 200", "= 1.5"], "bool": ["= true"], "decimal": ["> 100"],
        "date": ["> DATE '2000-01-01'"], "text": ["= 'red'", "LIKE '%e%'", "IN ('a', 'green', '')"], "large text": ["= 'green'", "> 'm'"],
        "view": ["= 'Zoë'", "LIKE 'a%'", "<> ''"],
    }
    if column in kinds:
        return f"{column} {turn.pick(['IS NULL', 'IS NOT NULL', *of_kind.get(kinds[column], [])])}"
    return turn.pick([f"id BETWEEN {row - 2} AND {row + 3}", f"id % {turn.pick([2, 100, 5000])} = 1", f"id < {row}", f"id >= {row}", "id < 0", "g IN (0, 2)"])


def make_statement(turn: Turn, kinds: dict[str, str], n: int) -> str:
    names = list(kinds)
    where = ""
    if turn.chance(0.75):
        where = " WHERE " + condition(turn, kinds, n) + (f" {turn.pick(['AND', 'OR'])} {condition(turn, kinds, n)}" if turn.chance(0.4) else "")
    some = ", ".join(turn.random.sample(names, turn.random.randint(1, len(names))))
    any_of = turn.pick(names)
    flat = turn.pick([name for name in names if kinds[name] not in NESTED] or ["g"])
    total = f"sum({turn.pick([name for name in names if kinds[name] in SUMMED] or ['id'])})"
    forms = [
        f"SELECT * FROM t{where} ORDER BY id",
        f"SELECT id, {some} FROM t{where} ORDER BY id",
        f"SELECT id, {some} FROM t{where} ORDER BY id{turn.pick(['', ' DESC'])} LIMIT {turn.pick([1, 10, 3000])}{turn.pick(['', ' OFFSET 5'])}",
        f"SELECT count(*) AS n FROM t{where}",
        f"SELECT count(*) AS n, count({any_of}) AS c, {total} AS s, max({flat}) AS m, min({flat}) AS l FROM t{where}",
        f"SELECT {flat}, count(*) AS n, {total} AS s FROM t{where} GROUP BY 1 ORDER BY 1 NULLS LAST",
        f"SELECT g, count(DISTINCT {flat}) AS n, max({flat}) AS m FROM t{where} GROUP BY 1 ORDER BY 1",
        f"SELECT DISTINCT {flat} FROM t{where} ORDER BY 1 NULLS FIRST",
        f"SELECT {flat}, id FROM t{where} ORDER BY 1 NULLS LAST, 2 LIMIT {turn.pick([5, 2000])}",
        f"SELECT a.id, b.{any_of} FROM t a JOIN t b ON a.id = b.id + 1 ORDER BY 1",
        f"SELECT id, (SELECT count(*) FROM t u WHERE u.id < 100) AS n FROM t{where} ORDER BY id LIMIT 50",
        f"SELECT id, {any_of} FROM t{where} UNION ALL SELECT id + 1000000, {any_of} FROM t{where} ORDER BY 1",
        f"WITH x AS (SELECT * FROM t{where}) SELECT x.id, y.{any_of} FROM x JOIN x y ON x.id = y.id ORDER BY 1 LIMIT 5000",
        f"SELECT id, row_number() OVER (PARTITION BY g ORDER BY id) AS r, lag({flat}) OVER (ORDER BY id) AS p FROM t{where} ORDER BY id",
    ]
    for name, kind in kinds.items():
        if kind == "list":
            forms += [f"SELECT id, len({name}) AS n, {name}[1] AS f, {name} FROM t{where} ORDER BY id"] * 2
        if kind == "record":
            forms += [f"SELECT id, {name}.a AS a, {name}.b AS b FROM t{where} ORDER BY id"] * 2
    return turn.pick(forms)


def difference(expected, got) -> tuple[object, object] | None:
    """What was expected and what came, at the first place where the two are not the same."""
    if not isinstance(expected, pa.Table) or not isinstance(got, pa.Table):
        return expected if isinstance(expected, Exception) else "an answer", got if isinstance(got, Exception) else "an answer"
    if expected.schema != got.schema or expected.num_rows != got.num_rows:
        return f"{expected.num_rows} rows of {expected.schema.types}", f"{got.num_rows} rows of {got.schema.types}"
    if expected.equals(got):
        return None
    for name in expected.schema.names:
        one, other = expected[name].combine_chunks(), got[name].combine_chunks()
        if not one.equals(other):
            row = next(i for i in range(len(one)) if not one.slice(i, 1).equals(other.slice(i, 1)))
            return f"{name} = {one[row]} in row {row}", other[row]
    return "the same columns", "others"


def outcome(run):
    try:
        return pa.table(run())
    except Exception as error:
        return error


def compare(trial: Trial, statement: str, how: str, expected, got) -> None:
    if isinstance(got, MemoryError):
        trial.counts["not enough memory"] += 1
    elif isinstance(expected, Exception) and isinstance(got, Exception):
        trial.counts["refused in both"] += 1
    elif wrong := difference(expected, got):
        trial.report("ANOTHER ANSWER THAN THE REGISTERED TABLE", statement, how, *wrong)
    else:
        trial.counts["right"] += 1
        trial.counts["right, with rows"] += got.num_rows > 0


def main() -> int:
    trial = Trial(__doc__)
    for turn in trial.turns():
        table, kinds, n, how = make_table(turn, trial.arguments.most_rows)
        threads = turn.pick([1, 2, 3, 4, 8, 8, 16, 32])
        limit = f"{turn.pick([1, 4, 16])} MiB" if turn.chance(0.15) else None
        with qe.Runtime(cpu_threads=threads, spill_directory=trial.folder / "spill") as runtime, qe.Session(runtime) as registered, qe.Session(runtime) as session:
            registered.register("t", table)
            for _ in range(turn.pick([3, 8, 15])):
                statement = make_statement(turn, kinds, n)
                way = turn.pick(["once", "once", "once", "at the same time", "from_arrow", "left early"])
                about = f"{way}, {threads} threads, limit {limit}, {how}"
                with trial.watched(statement, about):
                    expected = outcome(lambda: registered.sql(statement).collect())
                    if way == "once":
                        compare(trial, statement, about, expected, outcome(lambda: session.sql(statement, tables={"t": table}).collect(memory_limit=limit)))
                    elif way == "at the same time":
                        query = refusal = None
                        try:
                            query = session.sql(statement, tables={"t": table})
                        except Exception as error:
                            refusal = error
                        if query is None:
                            compare(trial, statement, about, expected, refusal)
                            continue
                        with ThreadPoolExecutor(3) as pool:
                            for got in pool.map(lambda _: outcome(query.collect), range(3)):
                                compare(trial, statement, about, expected, got)
                    else:
                        columns = ["id", *turn.random.sample(list(kinds), turn.random.randint(1, len(kinds)))]
                        query = session.from_arrow(table).select(*columns)
                        if way == "from_arrow":  # Without a condition the rows keep their order.
                            expected = outcome(lambda: registered.sql(f"SELECT {', '.join(columns)} FROM t ORDER BY id").collect())
                            compare(trial, f"from_arrow(t).select({columns})", about, expected, outcome(query.collect))
                        else:  # What the other threads have read has to be given back.
                            with query.stream() as stream:
                                next(iter(stream), None)
                            trial.counts["left early"] += 1
            if left := runtime.stats()["working_live_bytes"]:
                trial.report("MEMORY STAYS IN USE", "after all statements of this turn", how, 0, left)
    return trial.finish()


if __name__ == "__main__":
    sys.exit(main())
