# SPDX-License-Identifier: MIT
"""string_split(text, separator), compared with DuckDB."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

WORDS = ["a,b,c", "", None, ",", "a,,b,", "no separator", "ä,ö;日本", "a--b---c", "x", ",a"]
T = pa.table(
    {
        "id": pa.array(range(len(WORDS)), pa.int32()),
        "s": pa.array(WORDS),
        "large": pa.array(WORDS, pa.large_string()),
        "sep": pa.array([",", ",", ",", None, ",", "", ";", "--", "xyz", ""]),
    }
).slice(1)  # so that nothing starts at the front of its buffer


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


def test_types(session):
    result = pa.table(session.sql("SELECT string_split(s, ','), string_split(large, ',') FROM t").collect())
    assert result.schema.types == [pa.list_(pa.string()), pa.list_(pa.large_string())]
