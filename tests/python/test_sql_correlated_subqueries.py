"""The size of the plan of correlated subqueries. Their answers are in tests/sql_templates/correlated.py."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({"id": [1, 2, 3, 4, 5, 6, 7], "k": [1, 1, 2, 2, 3, None, 1], "v": [10, 20, 30, None, 50, 60, 10]})
TABLES = {"t": T, "t0": T.slice(0, 0), "x": pa.table({"k": [1, 2, 3], "m": [12, 45, 1]}),
          "u": pa.table({"k": [1, 2, 2, 5, None, 2], "w": [15, 200, 40, 500, 7, None]})}


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        for name, table in TABLES.items():
            s.register(name, table)
        yield s


@pytest.mark.parametrize("form", ["select", "one row", "where", "not in", "any", "divide", "lateral"])
@pytest.mark.parametrize("tail", [" LIMIT 100", " UNION ALL SELECT id FROM t0"])
def test_each_subquery_adds_the_same_work(session, form, tail):
    # A LIMIT without ORDER BY and a UNION ALL stop the engine from sharing repeated inputs. Each
    # subquery reads the rows before it twice, so without care the work would double with every one.
    def operators(count):
        steps = range(count)
        where = {
            "where": "(SELECT count(*) FROM u WHERE u.k <> t.k + {i}) >= 0",
            "not in": "id NOT IN (SELECT u.k FROM u WHERE u.k <> t.k + {i} AND u.k > 100)",
            "any": "v <> ALL (SELECT u.w FROM u WHERE u.k <> t.k + {i} AND u.w > 100)",
            "divide": "(SELECT count(*) FROM u WHERE u.k <> t.k + {i}) / 1 >= 0",
        }
        if form == "select":
            added = " + ".join(f"(SELECT count(*) FROM u WHERE u.k < t.k + {i})" for i in steps)
            sql = f"SELECT id * 0 + {added} AS id FROM t"
        elif form == "one row":
            added = " + ".join(f"coalesce((SELECT m FROM x WHERE x.k <= t.k - 2 + {i} * 0), 0)" for i in steps)
            sql = f"SELECT id * 0 + {added} AS id FROM t"
        elif form == "lateral":
            sql = "SELECT id FROM t" + "".join(f", LATERAL (SELECT max(w) FROM u WHERE u.k < t.k + {i}) l{i}" for i in steps)
        else:
            sql = "SELECT id FROM t WHERE " + " AND ".join(where[form].format(i=i) for i in steps)
        result = session.sql(sql + tail).collect(profile=True)
        assert result.num_rows > 0
        return len(result.profile.to_dict()["operators"])

    two, four, six = operators(2), operators(4), operators(6)
    assert six - four == four - two


@pytest.mark.parametrize("kind", [pa.large_string(), pa.large_binary()])
def test_an_outer_column_of_a_type_that_only_arrow_has(session, kind):
    table = pa.table({"id": [1, 2, 3], "c": pa.array(["x", None, ""], kind)})
    query = "SELECT id, (SELECT count(*) FROM u WHERE u.w < 40 AND o.c IS NOT NULL) AS n FROM o ORDER BY id"
    assert pa.table(session.sql(query, tables={"o": table}).collect())["n"].to_pylist() == [2, 0, 2]
