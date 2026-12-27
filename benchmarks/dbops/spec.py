"""The questions of db-benchmark ("database-like ops benchmark"), on data and with queries of our own.

H2O.ai started that benchmark and DuckDB Labs keeps it: https://duckdblabs.github.io/db-benchmark/.
It asks ten questions about one table (grouping) and five about four tables (joins), all of
them in memory. We took the questions and the shape of the data from its description, and
wrote the generator (generate.py), the SQL and everything else ourselves. Our numbers cannot
be compared with those of its page. What differs is in README.md.
"""
from __future__ import annotations

from dataclasses import dataclass

GROUPING, JOIN = "grouping", "join"


@dataclass(frozen=True)
class DataSet:
    """One table to group, or one large table and three to join it with."""
    task: str
    rows: int
    keys: int = 100  # Grouping: distinct values of the small keys. The large keys have rows / keys.
    nulls: int = 0  # Percent.
    ordered: bool = False

    @property
    def name(self) -> str:
        parts = [self.task, f"{self.rows:.0e}".replace("e+0", "e")]
        if self.task == GROUPING:
            parts.append(f"k{self.keys}")
        return "-".join([*parts, *([f"nulls{self.nulls}"] if self.nulls else []), *(["sorted"] if self.ordered else [])])

    @property
    def tables(self) -> tuple[str, ...]:
        return ("g",) if self.task == GROUPING else ("x", "small", "medium", "big")


def data_sets(rows: int) -> tuple[DataSet, ...]:
    """The eight sets of one size: the plain one of each task first, and then one change at a time."""
    return (
        DataSet(GROUPING, rows), DataSet(GROUPING, rows, keys=10), DataSet(GROUPING, rows, keys=2),
        DataSet(GROUPING, rows, nulls=5), DataSet(GROUPING, rows, ordered=True),
        DataSet(JOIN, rows), DataSet(JOIN, rows, nulls=5), DataSet(JOIN, rows, ordered=True),
    )


SIZES = (10_000_000, 100_000_000)
ALL_DATA_SETS = {data.name: data for rows in (100_000, 1_000_000, *SIZES) for data in data_sets(rows)}


@dataclass(frozen=True)
class Query:
    id: str
    question: str
    sql: str
    # The columns that name a row of the answer. Together they are unique, except in g8 and the joins.
    keys: tuple[str, ...]


def _q(id: str, question: str, sql: str, keys: str) -> Query:
    return Query(id, question, " ".join(sql.split()), tuple(keys.split()))


# The columns of g: id1, id2 (few texts), id3 (many texts), id4, id5 (few integers), id6 (many
# integers), v1 (1 to 5), v2 (1 to 15), v3 (0 to 100, six digits).
_X = "x.id1, x.id2, x.id3, x.id4, x.id5, x.id6, x.v1"

QUERIES = {q.id: q for q in (
    _q("g1", "Sum for each of a few texts",
       "SELECT id1, sum(v1) AS v1 FROM g GROUP BY id1", "id1"),
    _q("g2", "Sum for each pair of a few texts",
       "SELECT id1, id2, sum(v1) AS v1 FROM g GROUP BY id1, id2", "id1 id2"),
    _q("g3", "Sum and mean for each of many texts",
       "SELECT id3, sum(v1) AS v1, avg(v3) AS v3 FROM g GROUP BY id3", "id3"),
    _q("g4", "Three means for each of a few integers",
       "SELECT id4, avg(v1) AS v1, avg(v2) AS v2, avg(v3) AS v3 FROM g GROUP BY id4", "id4"),
    _q("g5", "Three sums for each of many integers",
       "SELECT id6, sum(v1) AS v1, sum(v2) AS v2, sum(v3) AS v3 FROM g GROUP BY id6", "id6"),
    _q("g6", "Exact median and standard deviation for each pair of a few integers",
       "SELECT id4, id5, median(v3) AS middle, stddev_samp(v3) AS deviation FROM g GROUP BY id4, id5", "id4 id5"),
    _q("g7", "Range over two columns for each of many texts",
       "SELECT id3, max(v1) - min(v2) AS span FROM g GROUP BY id3", "id3"),
    _q("g8", "The two largest values for each of many integers",
       """SELECT id6, v3 FROM (SELECT id6, v3, row_number() OVER (PARTITION BY id6 ORDER BY v3 DESC) AS place
          FROM g WHERE v3 IS NOT NULL) AS ranked WHERE place <= 2""", "id6"),
    _q("g9", "Squared correlation for each pair of a text and an integer, both few",
       "SELECT id2, id4, power(corr(v1, v2), 2) AS r2 FROM g GROUP BY id2, id4", "id2 id4"),
    _q("g10", "Sum and count for each combination of all six keys, nearly one for each row",
       """SELECT id1, id2, id3, id4, id5, id6, sum(v3) AS v3, count(*) AS n FROM g
          GROUP BY id1, id2, id3, id4, id5, id6""", "id1 id2 id3 id4 id5 id6"),
    _q("j1", "With a small table, on an integer",
       f"SELECT {_X}, small.id4 AS small_id4, small.v2 FROM x JOIN small ON x.id1 = small.id1",
       "id1 id2 id3 small_id4"),
    _q("j2", "With a medium table, on an integer",
       f"""SELECT {_X}, medium.id1 AS medium_id1, medium.id4 AS medium_id4, medium.id5 AS medium_id5, medium.v2
           FROM x JOIN medium ON x.id2 = medium.id2""", "id1 id2 id3 medium_id1 medium_id4 medium_id5"),
    _q("j3", "The same, and rows of x without a partner stay",
       f"""SELECT {_X}, medium.id1 AS medium_id1, medium.id4 AS medium_id4, medium.id5 AS medium_id5, medium.v2
           FROM x LEFT JOIN medium ON x.id2 = medium.id2""", "id1 id2 id3 medium_id1 medium_id4 medium_id5"),
    _q("j4", "With a medium table, on a text",
       f"""SELECT {_X}, medium.id1 AS medium_id1, medium.id2 AS medium_id2, medium.id4 AS medium_id4, medium.v2
           FROM x JOIN medium ON x.id5 = medium.id5""", "id1 id2 id3 medium_id1 medium_id2 medium_id4"),
    _q("j5", "With a table as large as x, on an integer",
       f"""SELECT {_X}, big.id1 AS big_id1, big.id2 AS big_id2, big.id4 AS big_id4, big.id5 AS big_id5,
           big.id6 AS big_id6, big.v2 FROM x JOIN big ON x.id3 = big.id3""",
       "id1 id2 id3 big_id1 big_id2 big_id4 big_id5 big_id6"),
)}


def queries_of(task: str) -> list[Query]:
    return [q for q in QUERIES.values() if q.id.startswith(task[0])]
