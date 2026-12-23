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


def _dataset(root, *, rows=7000, row_group_size=2048):
    """One prepared table whose keys and text overflow a dictionary and whose flag does not.

    Its row groups are larger than the configured size, as in generated TPC-H
    tables, so DuckDB moves their boundaries.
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
    pq.write_table(table, path, compression="zstd", row_group_size=row_group_size + 52)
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
    prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2", threads=1)

    written = tmp_path / "v2/tables/orders.parquet"
    assert pq.read_table(written).cast(table.schema).equals(table)
    metadata = pq.read_metadata(written)
    assert [metadata.row_group(g).num_rows for g in range(metadata.num_row_groups)] == [2048, 2100, 2100, 752]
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


def test_results_on_rewritten_files_name_their_source(tmp_path):
    _dataset(tmp_path / "source")
    prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2", threads=1)
    original, rewritten = (harness.dataset_origin(tmp_path / name) for name in ("source", "v2"))
    assert original["rewrite"] is None
    assert rewritten["rewrite"]["source_manifest_sha256"] == original["manifest_sha256"]
    assert rewritten["manifest_sha256"] != original["manifest_sha256"]
    assert rewritten["rewrite"]["parquet_version"] == "V2"
    assert rewritten["files_sha256"] != original["files_sha256"]

    # Other answers and other notes in the manifest, but the same tables.
    manifest = json.loads((tmp_path / "source/manifest.json").read_text())
    manifest["queries"], manifest["threads"] = {}, 99
    (tmp_path / "source/manifest.json").write_text(json.dumps(manifest))
    changed = harness.dataset_origin(tmp_path / "source")
    assert changed["files_sha256"] == original["files_sha256"]
    assert changed["manifest_sha256"] != original["manifest_sha256"]


def test_partitioned_dataset(tmp_path):
    source = tmp_path / "source"
    (source / "tables/hits").mkdir(parents=True)
    (source / "golden").mkdir()
    files, tables = [], {}
    for name, start in (("hits_00", 0), ("hits_01", 5000)):
        path = source / f"tables/hits/{name}.parquet"
        tables[name] = pa.table({"WatchID": pa.array(range(start, start + 5000))})
        pq.write_table(tables[name], path, compression="snappy", row_group_size=2048)
        files.append({"file": f"tables/hits/{name}.parquet", "rows": 5000,
                      "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
    (source / "manifest.json").write_text(json.dumps({
        "row_group_size": 2048, "compression": "snappy", "tables": {"hits": {"files": files}}, "queries": {}}))
    prepare_parquet.rewrite(source, tmp_path / "v2", threads=1)

    manifest = json.loads((tmp_path / "v2/manifest.json").read_text())
    assert manifest["compression"] == "zstd"
    size = 0
    for item, name in zip(manifest["tables"]["hits"]["files"], tables, strict=True):
        written = tmp_path / "v2" / item["file"]
        assert pq.read_table(written)["WatchID"].equals(tables[name]["WatchID"])
        assert item["sha256"] == hashlib.sha256(written.read_bytes()).hexdigest()
        metadata = pq.read_metadata(written)
        size += sum(metadata.row_group(g).column(0).total_compressed_size for g in range(metadata.num_row_groups))
    assert manifest["rewrite"]["columns"]["hits"]["WatchID"]["after"] == {
        "encodings": ["DELTA_BINARY_PACKED"], "bytes": size}


def test_v1_control_uses_plain_from_the_same_writer(tmp_path):
    _dataset(tmp_path / "source")
    prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v1", version="V1", threads=1)
    assert _encodings(tmp_path / "v1/tables/orders.parquet", "key") == {"PLAIN"}


def test_refuses_existing_output_and_unlisted_or_changed_inputs(tmp_path):
    _dataset(tmp_path / "source")
    (tmp_path / "taken").mkdir()
    with pytest.raises(FileExistsError):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "taken")
    with pytest.raises(ValueError, match="outside the dataset"):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "source/tables/v2")
    extra = tmp_path / "source/tables/extra.parquet"
    pq.write_table(pa.table({"key": [1]}), extra)
    with pytest.raises(ValueError, match="Parquet files differ"):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2")
    extra.unlink()
    path = tmp_path / "source/tables/orders.parquet"
    pq.write_table(pa.table({"key": [1]}), path)
    with pytest.raises(ValueError, match="corrupt Parquet input"):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2")
    assert sorted(p.name for p in tmp_path.iterdir()) == ["source", "taken"]


def test_row_group_size_cannot_carry_sql(tmp_path):
    _dataset(tmp_path / "source")
    manifest = tmp_path / "source/manifest.json"
    content = json.loads(manifest.read_text())
    content["row_group_size"] = f"2048); COPY (SELECT 1) TO '{tmp_path}/injected.parquet' (FORMAT PARQUET"
    manifest.write_text(json.dumps(content))
    with pytest.raises(ValueError, match="row_group_size must be a positive integer"):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2", threads=1)
    assert [p.name for p in tmp_path.iterdir()] == ["source"]


@pytest.mark.parametrize("swapped,group_size,message", [
    (3000, 2090, "values changed rewriting rows 2090-4180"),
    (None, 2000, "unexpected row groups"),
    (None, 7000, "unexpected row groups"),
])
def test_damaged_output_is_rejected_and_leaves_no_dataset(tmp_path, monkeypatch, swapped, group_size, message):
    table = _dataset(tmp_path / "source")
    real = prepare_parquet._row_group_starts

    def damaged(path):
        """Replace the file DuckDB just wrote by one with two rows swapped, or with other groups."""
        if "source" not in path.parts:
            rows = list(range(len(table)))
            if swapped:
                rows[swapped], rows[swapped + 1] = rows[swapped + 1], rows[swapped]
            pq.write_table(table.take(rows), path, row_group_size=group_size)
        return real(path)

    monkeypatch.setattr(prepare_parquet, "_row_group_starts", damaged)
    with pytest.raises(ValueError, match=message):
        prepare_parquet.rewrite(tmp_path / "source", tmp_path / "v2", threads=1)
    assert [p.name for p in tmp_path.iterdir()] == ["source"]
