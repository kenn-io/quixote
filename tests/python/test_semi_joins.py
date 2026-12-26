"""Joins that are only asked which rows have a partner, over files whose statistics tell that keys repeat."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    folder = tmp_path_factory.mktemp("semi_joins")
    tables = {
        "shops": {"shop": range(20), "town": [i % 4 for i in range(20)]},
        "visits": {"shop": [i * 7 % 20 for i in range(100)], "day": [i % 10 for i in range(100)]},
        "wide": {"shop": [i * 7 % 20 * 1000 for i in range(100)]},
        # Every id once. As doubles, all of them are the same number.
        "ids": {"id": [2**60 + i for i in range(100)], "day": [i % 10 for i in range(100)]},
        "twice": {"id": [2**60 + i // 2 for i in range(200)]},
    }
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        for name, columns in tables.items():
            pq.write_table(pa.table({k: pa.array(v, pa.int64()) for k, v in columns.items()}), folder / f"{name}.parquet")
            s.register(name, folder / f"{name}.parquet")
        yield s


@pytest.mark.parametrize("source, joined", [
    ("visits JOIN visits AS v ON visits.shop = v.shop", 100),  # Five partners for each. There are only twenty shops.
    ("visits JOIN wide ON visits.shop * 1000 = wide.shop", 500),  # The statistics do not tell that keys repeat.
])
def test_a_join_below_distinct_gives_a_row_once_if_keys_repeat(session, source, joined):
    result = session.sql(f"SELECT DISTINCT visits.day FROM {source}").collect(profile=True)
    assert sorted(pa.table(result)["day"].to_pylist()) == list(range(10))
    assert [op["rows_out"] for op in result.profile.operators if op["name"] == "HashJoin"] == [joined]


@pytest.mark.parametrize("source, kind", [
    ("ids JOIN ids AS other ON ids.id = other.id", "inner"),  # One partner for each, so nothing is gained.
    ("ids JOIN ids AS other ON ids.id = other.id AND ids.day = other.day", "inner"),
    ("ids JOIN twice ON ids.id = twice.id", "right_semi"),
])
def test_the_range_of_large_ids_is_exact(session, source, kind):
    result = session.sql(f"SELECT DISTINCT ids.day FROM {source}").collect(profile=True)
    assert sorted(pa.table(result)["day"].to_pylist()) == list(range(10))
    assert [op["detail"] for op in result.profile.operators if op["name"] == "HashJoin"] == [kind]


def test_a_condition_on_the_repeated_side_still_holds(session):
    result = session.sql("""SELECT shop FROM shops WHERE shop IN
        (SELECT a.shop FROM visits AS a JOIN visits AS b ON a.shop = b.shop WHERE a.day < 5 AND b.day = 7)""").collect()
    days = {(i * 7 % 20, i % 10) for i in range(100)}
    assert sorted(pa.table(result)["shop"].to_pylist()) == sorted({s for s, d in days if d < 5 and (s, 7) in days})
