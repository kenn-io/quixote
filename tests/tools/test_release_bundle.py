"""Assemble usable artifacts without rebuilding or changing qualified bytes."""
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import shutil
import tarfile
import zipfile

import pytest

from test_wheel_manifest import candidates


@pytest.fixture
def artifacts(candidates, tmp_path):
    source, wheels = candidates
    root = tmp_path / "artifacts"
    (root / "quixote-source").mkdir(parents=True)
    shutil.move(source, root / "quixote-source" / source.name)
    lines = (wheels / "build.log").read_text().splitlines()
    platform_tags = {"linux": "x86_64", "linux-aarch64": "aarch64", "macos": "macosx", "windows": "win_"}
    platform_evidence = {"linux": "linux", "linux-aarch64": "linux-aarch64", "macos": "darwin", "windows": "windows"}
    for platform in platform_tags:
        target = root / f"quixote-wheels-{platform}" / platform
        (target / "evidence").mkdir(parents=True)
        for wheel in list(wheels.glob("*.whl")):
            if platform_tags[platform] in wheel.name:
                shutil.move(wheel, target / wheel.name)
        suffix = platform_evidence[platform]
        for record in list((wheels / "evidence").glob(f"*-{suffix}")):
            shutil.move(record, target / "evidence" / record.name)
        modules = {json.loads(record.read_text())["module"]["sha256"]
                   for record in (target / "evidence").glob("*/artifact.json")}
        receipts = [line for line in lines if line.startswith("QUIXOTE_WHEEL_INTEROP_OK ")
                    and json.loads(line.split(" ", 1)[1])["module_sha256"] in modules]
        (target / "build.log").write_text("\n".join([lines[0], *receipts]) + "\n")
        name = {"linux": "linux-x86_64.tar.gz", "linux-aarch64": "linux-aarch64.tar.gz", "macos": "macos-arm64.tar.gz", "windows": "windows-x86_64.zip"}[platform]
        (target / f"quixote-{name}").write_bytes(b"program for " + platform.encode())
    guide = root / "quixote-release-docs/quixote_engine-0.1.0a1/build/docs/site"
    guide.mkdir(parents=True)
    (guide / "index.html").write_bytes(b"<h1>Quixote</h1>")
    (guide / "llms.txt").write_bytes(b"Guide for agents\n")
    for platform in ("linux", "linux-aarch64", "macos"):
        sdk = root / f"quixote-sdk-{platform}" / "sdk-qualified"
        prefix = sdk / "relocated-parquet"
        (prefix / "lib/cmake/Quixote").mkdir(parents=True)
        (prefix / "lib/cmake/Quixote/QuixoteConfig.cmake").write_bytes(b"SDK config")
        (prefix / "lib/libquixote_core.a").write_bytes(platform.encode())
        (prefix / "include/quixote").mkdir(parents=True)
        (prefix / "include/quixote/query.h").write_bytes(b"installed header\n")
        (sdk / "installed-parquet.json").write_text(json.dumps({"files": {
            "lib/cmake/Quixote/QuixoteConfig.cmake": hashlib.sha256(b"SDK config").hexdigest(),
            "lib/libquixote_core.a": hashlib.sha256(platform.encode()).hexdigest(),
            "include/quixote/query.h": hashlib.sha256(b"installed header\n").hexdigest(),
        }}))
        for name in ("dev", "parquet", "consumer-core", "consumer-parquet",
                     "consumer-parquet-core-only"):
            (sdk / f"native-{name}.json").write_text(json.dumps({
                "tests": {"tests": [{"name": "consumer"}]}, "files": {"consumer": {"sha256": "0" * 64, "size": 3}}}))
    return root


@pytest.fixture
def bundle_tool(monkeypatch):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / "scripts"))
    spec = importlib.util.spec_from_file_location("release_bundle", root / "scripts/release_bundle.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_bundle_preserves_installed_payloads_and_records_all_bytes(artifacts, bundle_tool, tmp_path):
    output = tmp_path / "bundle"
    bundle_tool.build_bundle(artifacts, output, revision="a" * 40,
                             run_url="https://github.com/example/quixote/actions/runs/123")
    assert len(list((output / "wheels/linux").glob("*.whl"))) == 5
    assert len(list((output / "wheels/linux-aarch64").glob("*.whl"))) == 5
    assert len(list((output / "wheels/macos").glob("*.whl"))) == 5
    assert len(list((output / "wheels/windows").glob("*.whl"))) == 5
    assert (output / "sdk/linux/lib/libquixote_core.a").read_bytes() == b"linux"
    assert (output / "sdk/linux-aarch64/lib/libquixote_core.a").read_bytes() == b"linux-aarch64"
    assert (output / "sdk/macos/lib/libquixote_core.a").read_bytes() == b"macos"
    assert (output / "docs/index.html").read_bytes() == b"<h1>Quixote</h1>"
    assert (output / "README.md").read_bytes() == b"Install instructions from this source archive"
    assert b"- Changes from this source archive" in (output / "CHANGELOG.md").read_bytes()
    assert (output / "examples/getting_started.py").read_bytes() == b"print('quickstart')\n"
    assert (output / "data/tpch_q6.parquet").read_bytes() == b"fixture parquet"
    programs = {path.name: path.read_bytes() for path in (output / "command").iterdir()}
    sums = programs.pop("SHA256SUMS").decode()
    assert programs == {"quixote-linux-x86_64.tar.gz": b"program for linux", "quixote-linux-aarch64.tar.gz": b"program for linux-aarch64",
                        "quixote-macos-arm64.tar.gz": b"program for macos", "quixote-windows-x86_64.zip": b"program for windows"}
    assert sums == "".join(f"{hashlib.sha256(data).hexdigest()}  {name}\n" for name, data in sorted(programs.items()))
    assert not [path for path in (output / "wheels").rglob("quixote-*") if "evidence" not in path.parts]
    receipt = json.loads((output / "qualification.json").read_text())
    assert receipt["revision"] == "a" * 40
    assert receipt["run_url"].endswith("/123")
    assert receipt["version"] == "0.1.0a1"
    for line in (output / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        assert hashlib.sha256((output / name).read_bytes()).hexdigest() == digest
    assert {line.split("  ", 1)[1] for line in (output / "SHA256SUMS").read_text().splitlines()} == {
        str(path.relative_to(output)) for path in output.rglob("*")
        if path.is_file() and path != output / "SHA256SUMS"}
    with pytest.raises(FileExistsError):
        bundle_tool.build_bundle(artifacts, output, revision="b" * 40, run_url="other")
    assert json.loads((output / "qualification.json").read_text()) == receipt


@pytest.mark.parametrize("fault", ["wheel", "windows-wheel", "sdk", "no-native", "no-native-tests", "no-native-files", "no-program", "two-programs", "guide"])
def test_failed_input_leaves_no_candidate(artifacts, bundle_tool, tmp_path, fault):
    if fault == "wheel":
        next((artifacts / "quixote-wheels-linux/linux").glob("*.whl")).write_bytes(b"changed wheel")
    elif fault == "windows-wheel":
        next((artifacts / "quixote-wheels-windows/windows").glob("*.whl")).unlink()
    elif fault == "sdk":
        shutil.rmtree(artifacts / "quixote-sdk-macos/sdk-qualified/relocated-parquet")
    elif fault == "no-program":
        (artifacts / "quixote-wheels-macos/macos/quixote-macos-arm64.tar.gz").unlink()
    elif fault == "two-programs":
        (artifacts / "quixote-wheels-linux/linux/quixote-0.1.0-linux-x86_64.tar.gz").write_bytes(b"of an older build")
    elif fault == "no-native":
        (artifacts / "quixote-sdk-linux/sdk-qualified/native-parquet.json").unlink()
    elif fault in ("no-native-tests", "no-native-files"):
        path = artifacts / "quixote-sdk-linux/sdk-qualified/native-parquet.json"
        record = json.loads(path.read_text())
        if fault == "no-native-tests":
            record["tests"]["tests"] = []
        else:
            record["files"] = {}
        path.write_text(json.dumps(record))
    else:
        (artifacts / "quixote-release-docs/quixote_engine-0.1.0a1/build/docs/site/index.html").unlink()
    output = tmp_path / "bundle"
    with pytest.raises((ValueError, FileNotFoundError, zipfile.BadZipFile)):
        bundle_tool.build_bundle(artifacts, output, revision="a" * 40, run_url="fixture")
    assert not output.exists()


@pytest.mark.parametrize("platform", ["linux", "linux-aarch64", "macos"])
@pytest.mark.parametrize("file", ["lib/libquixote_core.a", "include/quixote/query.h"])
@pytest.mark.parametrize("fault", ["missing", "changed"])
def test_sdk_payload_must_match_producer_inventory(artifacts, bundle_tool, tmp_path,
                                                  platform, file, fault):
    prefix = artifacts / f"quixote-sdk-{platform}/sdk-qualified/relocated-parquet"
    path = prefix / file
    if fault == "missing":
        path.unlink()
    else:
        path.write_bytes(b"changed installed file")
    assert (prefix / "lib/cmake/Quixote/QuixoteConfig.cmake").is_file()
    output = tmp_path / "bundle"
    with pytest.raises(ValueError, match="SDK inventory"):
        bundle_tool.build_bundle(artifacts, output, revision="a" * 40, run_url="fixture")
    assert not output.exists()


def test_sdk_without_producer_inventory_is_rejected(artifacts, bundle_tool, tmp_path):
    (artifacts / "quixote-sdk-linux/sdk-qualified/installed-parquet.json").unlink()
    output = tmp_path / "bundle"
    with pytest.raises(FileNotFoundError):
        bundle_tool.build_bundle(artifacts, output, revision="a" * 40, run_url="fixture")
    assert not output.exists()


def test_source_examples_cannot_write_outside_candidate(artifacts, bundle_tool, tmp_path):
    source, = (artifacts / "quixote-source").glob("*.tar.gz")
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    with tarfile.open(source) as archive:
        files = [(member, archive.extractfile(member).read()) for member in archive]
    with tarfile.open(source, "w:gz") as archive:
        for member, data in files:
            archive.addfile(member, io.BytesIO(data))
        member = tarfile.TarInfo("quixote_engine-0.1.0a1/examples/../../../escaped")
        member.size = 7
        archive.addfile(member, io.BytesIO(b"escaped"))
    after = hashlib.sha256(source.read_bytes()).hexdigest()
    for log in artifacts.glob("quixote-wheels-*/*/build.log"):
        log.write_text(log.read_text().replace(before, after))
    with pytest.raises(ValueError, match="source archive path"):
        bundle_tool.build_bundle(artifacts, tmp_path / "bundle", revision="a" * 40, run_url="fixture")
    assert not (tmp_path / "escaped").exists()


def test_changelog_without_release_section_is_rejected(artifacts, bundle_tool, tmp_path):
    source, = (artifacts / "quixote-source").glob("*.tar.gz")
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    with tarfile.open(source) as archive:
        files = [(member, archive.extractfile(member).read()) for member in archive]
    with tarfile.open(source, "w:gz") as archive:
        for member, data in files:
            if member.name.endswith("docs/user/changelog.md"):
                data = b"## Unreleased\n\n- Not released yet\n"
                member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    after = hashlib.sha256(source.read_bytes()).hexdigest()
    for log in artifacts.glob("quixote-wheels-*/*/build.log"):
        log.write_text(log.read_text().replace(before, after))
    output = tmp_path / "bundle"
    with pytest.raises(ValueError, match="changelog has no 0.1.0a1 section"):
        bundle_tool.build_bundle(artifacts, output, revision="a" * 40, run_url="fixture")
    assert not output.exists()
