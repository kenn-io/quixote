# SPDX-License-Identifier: MIT
"""Lists and structs of texts that Arrow stores in an unusual way. All others are in tests/sql_templates/made_values.py."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 240


@pytest.fixture(scope="module")
def rows():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime:

        def run(expression, data, where=""):
            with qe.Session(runtime) as session:
                session.register("t", data)
                result = pa.table(session.sql(f"SELECT {expression} FROM t {where}").collect())
            result.validate(full=True)
            return result.column(0).to_pylist()

        yield run


@pytest.mark.parametrize("kind", [pa.string(), pa.large_string()])
def test_bytes_under_nulls(rows, kind):
    full = pa.array([f"text {i}" for i in range(ROWS)], kind)
    every_third = pa.array([i % 3 != 0 for i in range(ROWS)])
    # The NULLs still have their bytes.
    texts = pa.Array.from_buffers(kind, ROWS, [every_third.buffers()[1], *full.buffers()[1:]])
    lists = pa.ListArray.from_arrays(pa.array(range(0, ROWS + 1, 2), pa.int32()), texts)
    data = pa.table({"id": range(ROWS // 2), "w": texts.slice(0, ROWS // 2), "l": lists}).slice(5)
    w = [f"text {i}" if i % 3 else None for i in range(ROWS)]
    pairs = [w[2 * i : 2 * i + 2] for i in range(ROWS // 2)]
    kept = range(5, ROWS // 2)
    assert rows("{'w': w, 'l': l}", data) == [{"w": w[i], "l": pairs[i]} for i in kept]
    assert rows("[w, w || '', 'x']", data) == [[w[i], w[i], "x"] for i in kept]
    assert rows("[l, [w], l[2:]]", data) == [[pairs[i], [w[i]], pairs[i][1:]] for i in kept]
