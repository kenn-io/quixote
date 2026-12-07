"""Write Vortex fixtures with Vortex's own Python package, not Quixote's writer.

Run from the repository root with the pinned upstream release:

    uv run --no-project --with vortex-data==0.93.0 --with pyarrow \
        python -I tests/fixtures/vortex/generate_upstream.py tests/fixtures/vortex
"""
import datetime
import sys
from pathlib import Path

import pyarrow as pa
import vortex

COLORS = ["red", "orange", "yellow", "green", "blue", "indigo", "violet"]


def sample() -> pa.Table:
    rows = range(1000)
    return pa.table({
        "id": pa.array(rows, pa.int64()),
        "name": pa.array([None if i % 10 == 0 else COLORS[i % 7] for i in rows], pa.utf8()),
        "price": pa.array([i * 0.5 for i in rows], pa.float64()),
        "day": pa.array([datetime.date(2020, 1, 1) + datetime.timedelta(days=i) for i in rows], pa.date32()),
    })


def unsupported() -> pa.Table:
    # Quixote has no fixed-size list type.
    pairs = pa.array([[i, -i] for i in range(10)], pa.list_(pa.int32(), 2))
    return pa.table({"id": pa.array(range(10), pa.int64()), "pair": pairs})


def main(out: Path) -> None:
    vortex.io.write(vortex.array(sample()), str(out / "upstream_sample.vortex"))
    vortex.io.write(vortex.array(unsupported()), str(out / "upstream_unsupported.vortex"))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
