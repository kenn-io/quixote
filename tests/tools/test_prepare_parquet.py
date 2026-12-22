"""Check that rewritten benchmark datasets keep their rows and change only their encodings."""
import hashlib
import json
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytest.importorskip("duckdb")

from benchmarks import prepare_parquet  # noqa: E402
from benchmarks.tpch import harness  # noqa: E402


def _dataset(root, *, rows=7000, row_group_size=3000):
    """One prepared table whose keys and text overflow a dictionary and whose flag does not.

    Its row groups are larger than the configured size, as in generated TPC-H tables.
    """
    table = pa.table({
        "key": pa.array(range(0, 3 * rows, 3), pa.int64()),
        "text": pa.array([None if i % 11 == 0 else f"value {i * 7919}" for i in range(rows)]),
        "price": pa.array([i / 7 for i in range(rows)], pa.float64()),
        "flag": pa.array([i % 2 for i in range(rows)], pa.int32()),
    })
    (root / "tables").mkdir(parents=True)
    (root / "golden").mkdir()
    path = root / "tables/orders.parquet"
    pq.write_table(table, path, compression="zstd", row_group_size=row_group_size + 100)
    pq.write_table(pa.table({"n": [rows]}), root / "golden/q01.parquet")
    (root / "manifest.json").write_text(json.dumps({
        "scale": "tiny", "row_group_size": row_group_size,
        "tables": {"orders": {"file": "tables/orders.parquet", "rows": rows, "bytes": path.stat().st_size,
                              "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}},
        "queries": {"Q01": {"file": "golden/q01.parquet", "rows": 1, "duckdb_median_ms": 5.0}},
    }))
    return table


def _encodings(path, column):
    metadata = pq.read_metadata(path)
    index = metadata.schema.names.index(column)
    return {e for g in range(metadata.num_row_groups) for e in metadata.row_group(g).column(index).encodings}


def test_v2_keeps_rows_and_groups_and_replaces_plain(tmp_path):
    table = _dataset(tmp_path / "source")
    original = (tmp_path / "source/tables/orders.parquet").read_bytes()
    prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2", threads=2)

    written = tmp_path / "v2/tables/orders.parquet"
    assert pq.read_table(written).cast(table.schema).equals(table)
    metadata = pq.read_metadata(written)
    assert [metadata.row_group(g).num_rows for g in range(metadata.num_row_groups)] == [3100, 3100, 800]
    assert metadata.row_group(0).column(0).compression == "ZSTD"
    assert _encodings(written, "key") == {"DELTA_BINARY_PACKED"}
    assert _encodings(written, "text") == {"DELTA_LENGTH_BYTE_ARRAY"}
    assert _encodings(written, "price") == {"BYTE_STREAM_SPLIT"}
    assert _encodings(written, "flag") == {"RLE_DICTIONARY"}
    assert (tmp_path / "source/tables/orders.parquet").read_bytes() == original

    # The new directory stands alone, and timings from other files are gone.
    manifest = harness.load_manifest(tmp_path / "v2")
    record = manifest["tables"]["orders"]
    assert record["sha256"] == hashlib.sha256(written.read_bytes()).hexdigest() != hashlib.sha256(original).hexdigest()
    assert record["bytes"] == written.stat().st_size
    assert manifest["queries"]["Q01"] == {"file": "golden/q01.parquet", "rows": 1}
    assert pq.read_table(tmp_path / "v2/golden/q01.parquet").to_pydict() == {"n": [7000]}
    assert manifest["rewrite"]["columns"]["orders"]["key"]["after"]["encodings"] == ["DELTA_BINARY_PACKED"]


def test_v1_control_uses_plain_from_the_same_writer(tmp_path):
    _dataset(tmp_path / "source")
    prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v1", version="V1", threads=2)
    assert _encodings(tmp_path / "v1/tables/orders.parquet", "key") == {"PLAIN"}


def test_refuses_existing_output_and_unlisted_or_changed_inputs(tmp_path):
    _dataset(tmp_path / "source")
    (tmp_path / "taken").mkdir()
    with pytest.raises(FileExistsError):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "taken")
    path = tmp_path / "source/tables/orders.parquet"
    pq.write_table(pa.table({"key": [1]}), path)
    with pytest.raises(ValueError, match="corrupt Parquet input"):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2")
    assert sorted(p.name for p in tmp_path.iterdir()) == ["source", "taken"]


@pytest.mark.parametrize("damage", ["order", "groups"])
def test_damaged_output_is_rejected_and_leaves_no_dataset(tmp_path, monkeypatch, damage):
    table = _dataset(tmp_path / "source")
    real = prepare_parquet._row_group_starts

    def damaged(path):
        """Swap two rows, or move a group boundary, in the file DuckDB just wrote."""
        if "source" not in path.parts:
            rows = [1, 0, *range(2, len(table))] if damage == "order" else range(len(table))
            pq.write_table(table.take(list(rows)), path, row_group_size=3000 if damage == "order" else 2900)
        return real(path)

    monkeypatch.setattr(prepare_parquet, "_row_group_starts", damaged)
    with pytest.raises(ValueError, match="values changed.* 0-3000" if damage == "order" else "unexpected row groups"):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2", threads=2)
    assert [p.name for p in tmp_path.iterdir()] == ["source"]
