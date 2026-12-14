# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==26.0.0", "vortex-data==0.93.0"]
# ///
"""Convert a prepared TPC-H or ClickBench dataset, keeping one file per input.

    uv run --no-project benchmarks/prepare_vortex.py --data-dir build/tpch-data/sf100
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory


def _sha256(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _inputs(data_dir: Path) -> dict[str, str]:
    tables = json.loads((data_dir / "manifest.json").read_text())["tables"]
    files = tables["hits"]["files"] if "hits" in tables else tables.values()
    return {item["file"]: item["sha256"] for item in files}


def _check_parquet(data_dir: Path, inputs: dict[str, str]) -> list[Path]:
    paths = sorted((data_dir / "tables").rglob("*.parquet"))
    if not paths or {p.relative_to(data_dir).as_posix() for p in paths} != inputs.keys():
        raise ValueError("Parquet files differ from the dataset manifest")
    for source in paths:
        if _sha256(source) != inputs[source.relative_to(data_dir).as_posix()]:
            raise ValueError(f"corrupt Parquet input {source.name}")
    return paths


def convert(data_dir: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    import vortex as vx

    out = data_dir / "vortex"
    if out.exists():
        raise FileExistsError(f"{out} already exists")
    inputs = _inputs(data_dir)
    hashes = {}
    with TemporaryDirectory(dir=data_dir) as stage:
        for source in _check_parquet(data_dir, inputs):
            name = source.relative_to(data_dir / "tables").with_suffix(".vortex")
            target = Path(stage) / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with pq.ParquetFile(source) as parquet:
                reader = pa.RecordBatchReader.from_batches(parquet.schema_arrow, parquet.iter_batches())
                vx.io.write(reader, str(target))
                if len(vx.open(str(target))) != parquet.metadata.num_rows:
                    raise ValueError(f"row count changed converting {name}")
            hashes[name.as_posix()] = _sha256(target)
            print(f"Wrote {name}", flush=True)
        (Path(stage) / "manifest.json").write_text(
            json.dumps({"writer": vx.__version__, "parquet": inputs, "vortex": hashes},
                       sort_keys=True, indent=2) + "\n"
        )
        Path(stage).rename(out)


def verify(data_dir: Path, *, check_parquet: bool = False) -> str:
    """Bind a suite to the exact Vortex files converted from its Parquet dataset."""
    root = data_dir / "vortex"
    manifest = (root / "manifest.json").read_bytes()
    records = json.loads(manifest)
    inputs = _inputs(data_dir)
    if inputs != records["parquet"]:
        raise ValueError("Vortex files come from a different Parquet dataset")
    if check_parquet:
        _check_parquet(data_dir, inputs)
    expected = {Path(name).relative_to("tables").with_suffix(".vortex") for name in inputs}
    if not expected or {p.relative_to(root) for p in root.rglob("*.vortex")} != expected:
        raise ValueError("Vortex files differ from the dataset manifest")
    for name in expected:
        if _sha256(root / name) != records["vortex"][name.as_posix()]:
            raise ValueError(f"corrupt Vortex input {name}")
    return hashlib.sha256(manifest).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    args = parser.parse_args()
    convert(args.data_dir)
