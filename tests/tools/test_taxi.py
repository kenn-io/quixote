"""Tests for the benchmark over a billion taxi trips, with a few hundred of them."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import random
import sys
import threading
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.taxi import answers, benchdb_runner, prepare
from benchmarks.taxi.queries import QUERIES

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")


def _write_month(directory: Path, year: int, month: int) -> None:
    """A month of trips with the column names and types that the files of its year have."""
    rng = random.Random(year * 100 + month)
    start, rows = dt.datetime(year, month, 1), 120
    pickup = [start + dt.timedelta(minutes=rng.randrange(28 * 24 * 60)) for _ in range(rows)]
    pickup[0] = dt.datetime(2098, 9, 11)  # As in the real files, a few dates are wrong.
    length = [dt.timedelta(seconds=rng.randrange(-60, 7200)) for _ in range(rows)]
    count = pa.float64() if 2019 <= year <= 2022 else pa.int64()
    place = pa.int32() if year >= 2023 else pa.int64()
    money = lambda low, high: pa.array([round(rng.uniform(low, high), 2) for _ in range(rows)])
    nothing = pa.nulls(rows)
    columns = {
        "VendorID": pa.array([rng.choice((1, 2)) for _ in range(rows)], place),
        "tpep_pickup_datetime": pa.array(pickup, pa.timestamp("us")),
        "tpep_dropoff_datetime": pa.array([a + b for a, b in zip(pickup, length, strict=True)], pa.timestamp("us")),
        "passenger_count": pa.array([rng.choice((None, 1, 2, 5)) for _ in range(rows)], count),
        "trip_distance": money(0, 30),
        "RatecodeID": pa.array([rng.choice((None, 1, 99)) for _ in range(rows)], count),
        "PULocationID": pa.array([rng.randrange(1, 5) for _ in range(rows)], place),
        "DOLocationID": pa.array([rng.randrange(1, 5) for _ in range(rows)], place),
        "fare_amount": money(-3, 90),
        "tip_amount": money(0, 20),
        "total_amount": money(0, 120),
        "congestion_surcharge": nothing if year < 2019 else money(0, 3),
        "Airport_fee" if year >= 2023 else "airport_fee": nothing if year < 2021 else money(0, 2),
    }
    if year >= 2025:
        columns["cbd_congestion_fee"] = money(0, 1)
    table = pa.table(columns)
    table = pa.concat_tables([table, table.slice(5, 3)])  # Some trips are there twice.
    pq.write_table(table, directory / f"yellow_tripdata_{year}-{month:02d}.parquet", compression="gzip")


@pytest.fixture
def raw(tmp_path: Path) -> Path:
    directory = tmp_path / "raw"
    directory.mkdir()
    for month in ((2014, 1), (2016, 3), (2017, 1), (2017, 6), (2018, 7), (2019, 2), (2023, 5), (2024, 6), (2025, 1)):
        _write_month(directory, *month)
    (directory / prepare.ZONES).write_text(
        'LocationID,Borough,Zone\n1,EWR,"Newark"\n2,Queens,"Jamaica Bay"\n3,Bronx,"Allerton"\n4,"N/A","Unknown"\n'
    )
    return directory


@pytest.fixture
def files(raw: Path) -> list[dict]:
    return [
        {"name": path.name, "bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        for path in sorted(raw.iterdir())
    ]


def test_run_measures_every_query_and_stops_at_a_wrong_answer(
    tmp_path: Path, raw: Path, files: list[dict], monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("duckdb")
    qe = pytest.importorskip("quixote")
    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    if not Path("/proc/self/clear_refs").exists():
        pytest.skip("the peak of the memory comes from /proc")
    corpus, results, stored = tmp_path / "Ann's trips", tmp_path / "results", tmp_path / "answers.json"
    monkeypatch.setattr(prepare, "FILES", files)
    monkeypatch.setattr(answers, "ANSWERS", stored)
    monkeypatch.setattr(benchdb_runner, "_import_staged_quixote", lambda _path: qe)
    benchdb_runner.main(["corpus", "--output", str(corpus), "--raw-dir", str(raw)])
    answers.main([str(corpus)])
    assert all(answer["rows"] for answer in json.loads(stored.read_text()).values())
    run = ["run", "--build-out", str(tmp_path), "--corpus-dir", str(corpus), "--results-dir", str(results),
           "--scratch-dir", str(tmp_path / "Ann's" / "scratch"), "--threads", "2"]  # fmt: skip

    benchdb_runner.main(run)
    records = {record["tags"]["name"]: record["stats"] for record in json.loads((results / "taxi.json").read_text())}
    for query in QUERIES:
        for kind, unit in (("time", "s"), ("cpu", "s"), ("memory", "B")):
            stats = records.pop(f"taxi-{kind}-{query.name}")
            assert stats["unit"] == unit
            assert stats["iterations"] == len(stats["data"]) == query.timed_runs
            assert min(stats["data"]) > 0
    on_disk = {f"taxi-disk-{query.name}" for query in QUERIES if query.records_disk}
    assert records.keys() == on_disk | {"taxi-time-total", "taxi-cpu-total", "taxi-disk-total"}

    # A part of the queries has no total, which would look like a gain.
    benchdb_runner.main([*run, "--queries", "one-month"])
    names = [record["tags"]["name"] for record in json.loads((results / "taxi.json").read_text())]
    assert names == ["taxi-time-one-month", "taxi-cpu-one-month", "taxi-memory-one-month"]

    (results / "taxi.json").unlink()
    wrong = json.loads(stored.read_text())
    wrong["duplicates"]["rows"][0][0] += 1
    stored.write_text(json.dumps(wrong))
    with pytest.raises(RuntimeError, match="wrong answer to duplicates"):
        benchdb_runner.main([*run, "--queries", "duplicates"])
    assert not (results / "taxi.json").exists()


def test_total_is_the_sum_of_the_fastest_runs() -> None:
    runs = {
        query.name: [benchdb_runner.Run(time=time, cpu=2 * time, memory=5, disk=7) for time in (2.0, 9.0, 1.0)]
        for query in QUERIES
    }
    records = {record["tags"]["name"]: record["stats"]["data"] for record in benchdb_runner.records(runs)}
    assert records["taxi-time-total"] == [1.0 * len(QUERIES)]
    assert records["taxi-cpu-total"] == [2.0 * len(QUERIES)]
    assert records["taxi-disk-total"] == [7 * len(QUERIES)]


def test_answers_may_differ_in_the_last_digits_of_floats_only() -> None:
    want = {"columns": ["n", "mean"], "rows": [[3, 0.1], [4, None]]}

    def rows(*values: list) -> str | None:
        return answers.difference({"columns": ["n", "mean"], "rows": list(values)}, want)

    assert rows([3, 0.1 + 1e-12], [4, None]) is None
    assert "row 0" in rows([3, 0.1001], [4, None])
    assert "row 1" in rows([3, 0.1], [5, None])
    assert "row 1" in rows([3, 0.1], [4, 0.0])
    assert "row 0" in rows([3.0, 0.1], [4, None])
    assert "1 rows" in rows([3, 0.1])
    assert "columns" in answers.difference({"columns": ["n", "average"], "rows": want["rows"]}, want)


@pytest.mark.parametrize("rows_at_once", [2, 100])
def test_a_written_file_has_to_be_in_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rows_at_once: int
) -> None:
    monkeypatch.setattr(benchdb_runner, "ROWS_AT_ONCE", rows_at_once)

    order = next(query.sorted_by for query in QUERIES if query.name == "sort-to-disk")

    def read(*rows: tuple[int, int, int, float]) -> dict:
        zone, pickup, dropoff, total = zip(*rows, strict=True)
        table = pa.table({
            "PULocationID": zone,
            "tpep_pickup_datetime": pa.array([dt.datetime(2017, 1, day) for day in pickup], pa.timestamp("us")),
            "tpep_dropoff_datetime": pa.array([dt.datetime(2017, 2, day) for day in dropoff], pa.timestamp("us")),
            "total_amount": total,
        })  # fmt: skip
        pq.write_table(table, tmp_path / "out.parquet")
        return benchdb_runner._read_back(tmp_path / "out.parquet", order)

    assert read((1, 3, 3, 2.0), (1, 3, 3, 2.0), (1, 3, 3, 9.0), (1, 3, 4, 1.0), (1, 9, 1, 1.0), (2, 1, 1, 0.5))["rows"] == [
        [6, 15.5, "2017-01-01T00:00:00", "2017-02-04T00:00:00"]
    ]
    first, last = (1, 1, 1, 1.0), (9, 9, 9, 9.0)
    for later, earlier in (
        ((3, 1, 1, 1.0), (2, 5, 5, 5.0)),
        ((2, 5, 1, 1.0), (2, 4, 5, 5.0)),
        ((2, 5, 5, 1.0), (2, 5, 4, 5.0)),
        ((2, 5, 5, 5.0), (2, 5, 5, 4.0)),
    ):
        # The two are in one batch or in two, depending on what is before them.
        for before in ([first], [first, first]):
            with pytest.raises(RuntimeError, match="not sorted"):
                read(*before, later, earlier, last)


def test_prepare_takes_only_the_right_files_and_goes_on_where_it_stopped(
    tmp_path: Path, raw: Path, files: list[dict]
) -> None:
    corpus, last = tmp_path / "corpus", files[-1]["name"]
    copy = partial(prepare.prepare, corpus, files, raw_dir=raw, source=None, pause=0)
    content = (raw / last).read_bytes()
    (raw / last).write_bytes(content[:-1] + b"?")
    with pytest.raises(SystemExit, match="is not the file"):
        copy()
    assert prepare.damaged(corpus, files) == [last]
    assert not list(corpus.rglob("*.part"))

    (raw / last).write_bytes(content)
    for file in files[:-1]:
        (raw / file["name"]).unlink()  # These are already there.
    copy()
    assert prepare.damaged(corpus, files) == []

    (corpus / "trips" / "more.parquet").write_bytes(b"")
    with pytest.raises(SystemExit, match="more.parquet"):
        copy()


def test_prepare_from_a_server_stops_at_the_first_refusal(tmp_path: Path, raw: Path, files: list[dict]) -> None:
    site = tmp_path / "site"
    (site / "misc").mkdir(parents=True)
    raw.rename(site / "trip-data")
    missing = site / "trip-data" / files[2]["name"]
    missing.rename(tmp_path / "later")
    (site / "trip-data" / prepare.ZONES).rename(site / "misc" / prepare.ZONES)
    asked = []

    class Handler(SimpleHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def do_GET(self) -> None:
            asked.append(self.path)
            super().do_GET()

    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=site))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        fetch = partial(
            prepare.prepare, tmp_path / "corpus", files, raw_dir=None,
            source=f"http://127.0.0.1:{server.server_port}", pause=0,
        )  # fmt: skip
        with pytest.raises(OSError, match="404"):
            fetch()
        assert len(asked) == 3
        (tmp_path / "later").rename(missing)
        fetch()
        assert len(asked) == 3 + len(files) - 2
    finally:
        server.shutdown()
        server.server_close()
    assert prepare.damaged(tmp_path / "corpus", files) == []
