"""Compare the same TPC-H query through both file readers."""
import datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.skipif(not (os.getenv("QUIXOTE_TEST_VORTEX") and os.getenv("QUIXOTE_TEST_PARQUET")),
                    reason="requires Vortex and Parquet")
def test_sql_parity_detects_stale_vortex_data(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pytest.importorskip("duckdb")
    money = pa.decimal128(15, 2)
    lines = pa.table({
        "l_orderkey": [1, 1],
        "l_linenumber": [1, 2],
        "l_shipdate": [datetime.date(1994, 3, 1), datetime.date(1995, 3, 1)],
        "l_quantity": pa.array([Decimal("2"), Decimal("3")], money),
        "l_discount": pa.array([Decimal("0.06"), Decimal("0.05")], money),
        "l_extendedprice": pa.array([Decimal("100"), Decimal("200")], money),
    })
    path = tmp_path / "lineitem.parquet"
    pq.write_table(lines, path)
    args = [sys.executable, "-m", "benchmarks.tpch.vortex_parity", "--queries", "6",
            "--threads", "2", "--io-threads", "1", "--parquet-dir", str(tmp_path),
            "--out-dir", str(tmp_path / "vortex")]
    root = Path(__file__).resolve().parents[2]
    profiles = tmp_path / "profiles"
    subprocess.run([*args, "--frontend", "both", "--profile-dir", str(profiles)], cwd=root, check=True)
    for frontend in ("plans", "sql"):
        for source, operator in (("parquet", "ParquetScan"), ("vortex", "VortexScan")):
            profile = json.loads((profiles / frontend / "Q06" / source / "profile.json").read_text())
            assert (profile["cpu_threads"], profile["io_threads"]) == (2, 1)
            scan, = [op for op in profile["operators"] if op["name"] == operator]
            assert scan["rows_in"] == 2

    # The remaining row fails the date predicate. The Parquet answer is now
    # NULL, while the previously converted Vortex file still yields 6.00.
    pq.write_table(lines.slice(1), path)
    stale = subprocess.run([*args, "--frontend", "sql", "--skip-convert"], cwd=root, capture_output=True, text=True)
    assert stale.returncode == 1
    assert "Q06 DIFFERENT" in stale.stdout
