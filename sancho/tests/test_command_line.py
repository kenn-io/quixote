"""The command line and the function `run`."""
import datetime as dt

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import sancho
from sancho.__main__ import main

PROGRAM = """
input trades
  series sym : text
  time ts : instant
  price : float
  measure trades = count()

table hours: each group of trades by sym, start = floor(ts, 1 h)
  keep trades
  close = last(price)
"""


@pytest.fixture
def folder(tmp_path):
    start = dt.datetime(2026, 3, 2, 15, tzinfo=dt.timezone.utc)
    table = pa.table({"sym": ["A", "A", "B"], "ts": pa.array([start, start + dt.timedelta(minutes=5), start], pa.timestamp("us", "UTC")), "price": [1.0, 2.0, 3.0]})
    pq.write_table(table, tmp_path / "trades.parquet")
    (tmp_path / "hours.sancho").write_text(PROGRAM)
    return tmp_path


def test_run(folder, capsys):
    assert main(["run", str(folder / "hours.sancho"), "--data", str(folder), "--out", str(folder / "out.parquet")]) == 0
    assert "2 rows" in capsys.readouterr().out
    assert pq.read_table(folder / "out.parquet").column("close").to_pylist() == [2.0, 3.0]
    data = {"trades": str(folder / "trades.parquet")}
    assert sancho.run(PROGRAM, data).equals(sancho.run(PROGRAM, data, reference=True))


def test_check(folder, capsys):
    assert main(["check", str(folder / "hours.sancho")]) == 0
    out = capsys.readouterr().out
    assert "a row for each group of trades" in out and "known 1 h after start" in out
    (folder / "wrong.sancho").write_text(PROGRAM + "  open = price\n")
    assert main(["check", str(folder / "wrong.sancho")]) == 1
    assert "wrong.sancho, line 11" in capsys.readouterr().err


def test_data_that_do_not_fit(folder, capsys):
    assert main(["run", str(folder / "hours.sancho"), "--data", str(folder / "nowhere")]) == 1
    assert "no Parquet files" in capsys.readouterr().err
    with pytest.raises(sancho.RunError, match="no column 'price'"):
        sancho.run(PROGRAM, {"trades": pq.read_table(folder / "trades.parquet").drop(["price"])})


def test_a_program_that_quixote_cannot_run_yet(folder, capsys):
    (folder / "refused.sancho").write_text(PROGRAM + "table t: each row of trades\n  x = text(ts)\n")
    call = ["run", str(folder / "refused.sancho"), "--data", str(folder)]
    assert main(call) == 1
    assert "Quixote cannot run this yet: text(…) of instant" in capsys.readouterr().err
    assert main([*call, "--reference"]) == 0
