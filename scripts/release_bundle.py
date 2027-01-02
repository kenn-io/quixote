#!/usr/bin/env -S uv run --no-sync python
"""Assemble a tested CI cohort for installation; never build or publish packages."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tarfile
import tempfile
import zipfile

from wheel_manifest import digest, require, write_manifest
from workspace import check

ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {"linux": "linux-x86_64", "linux-aarch64": "linux-aarch64", "macos": "macos-arm64", "windows": "windows-x86_64"}


def verify_native_tests(record_path):
    record = json.loads(record_path.read_text())
    require(record["tests"]["tests"] and record["files"], f"empty native qualification: {record_path}")


def build_bundle(artifacts, output, *, revision, run_url):
    artifacts, output = Path(artifacts).resolve(), Path(output).absolute()
    if output.exists():
        raise FileExistsError(output)
    source, = (artifacts / "quixote-source").glob("*.tar.gz")
    output.parent.mkdir(parents=True, exist_ok=True)
    # A failed validation must not leave a directory that looks ready to install.
    with tempfile.TemporaryDirectory(prefix=".quixote-candidate-", dir=output.parent) as temporary:
        staged = Path(temporary) / "candidate"
        staged.mkdir()
        for platform in ("linux", "linux-aarch64", "macos", "windows"):
            shutil.copytree(artifacts / f"quixote-wheels-{platform}" / platform,
                            staged / "wheels" / platform)
        for platform in ("linux", "linux-aarch64", "macos"):
            sdk = artifacts / f"quixote-sdk-{platform}"
            qualified = sdk / "sdk-qualified"
            for name in ("dev", "parquet", "consumer-core", "consumer-parquet",
                         "consumer-parquet-core-only"):
                verify_native_tests(qualified / f"native-{name}.json")
            prefix = qualified / "relocated-parquet"
            expected = json.loads((qualified / "installed-parquet.json").read_text())["files"]
            actual = {path.relative_to(prefix).as_posix(): digest(path)
                      for path in prefix.rglob("*") if path.is_file()}
            require(expected and actual == expected, f"SDK inventory differs: {platform}")
            shutil.copytree(prefix, staged / "sdk" / platform)
            shutil.copytree(sdk, staged / "evidence" / f"sdk-{platform}",
                            ignore=shutil.ignore_patterns("relocated-*"))
        write_manifest(source, staged / "wheels", staged / "wheel-manifest.json")
        manifest = json.loads((staged / "wheel-manifest.json").read_text())
        # The program quixote for each system. These and their checksums are the files of a release on GitHub.
        programs = staged / "command"
        programs.mkdir()
        for folder, platform in COMMANDS.items():
            name = f"quixote-{platform}" + (".zip" if folder == "windows" else ".tar.gz")
            found = sorted((staged / "wheels" / folder).glob("quixote-*.tar.gz")) + sorted((staged / "wheels" / folder).glob("quixote-*.zip"))
            require([path.name for path in found] == [name], f"not one program for {folder}: {found}")
            found[0].rename(programs / found[0].name)
        (programs / "SHA256SUMS").write_text("".join(f"{digest(path)}  {path.name}\n" for path in sorted(programs.iterdir())))
        guide = (artifacts / "quixote-release-docs" / source.name.removesuffix(".tar.gz")
                 / "build/docs/site")
        require((guide / "index.html").is_file(), "missing user guide")
        shutil.copytree(guide, staged / "docs")
        shutil.copy2(source, staged / source.name)
        documents = {
            Path("docs/release-bundle.md"): "README.md",
            Path("docs/user/changelog.md"): "CHANGELOG.md",
        }
        with tarfile.open(source) as tar:
            for member in tar:
                parts = Path(member.name).parts[1:]
                if not member.isfile() or not parts:
                    continue
                relative = Path(*parts)
                if parts[0] == "examples" or relative in (Path("LICENSE"), Path("NOTICE")):
                    target = staged / relative
                elif relative == Path("tests/fixtures/tpch_q6.parquet"):
                    target = staged / "data/tpch_q6.parquet"
                elif relative in documents:
                    target = staged / documents[relative]
                else:
                    continue
                require(".." not in relative.parts, "invalid source archive path")
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(tar.extractfile(member).read())
        require((staged / "data/tpch_q6.parquet").is_file() and
                (staged / "examples/getting_started.py").is_file(), "missing runnable examples")
        require(all((staged / name).is_file() for name in documents.values()),
                "missing release documents in source archive")
        changelog = (staged / "CHANGELOG.md").read_text(encoding="utf-8").splitlines()
        require(f"## {manifest['version']}" in changelog,
                f"changelog has no {manifest['version']} section")
        receipt = dict(version=manifest["version"], source=manifest["source"],
                       revision=revision, run_url=run_url,
                       packager_sha256=digest(__file__))
        (staged / "qualification.json").write_text(json.dumps(receipt, indent=2) + "\n")
        files = sorted(path for path in staged.rglob("*") if path.is_file())
        (staged / "SHA256SUMS").write_text("".join(
            f"{digest(path)}  {path.relative_to(staged).as_posix()}\n" for path in files))
        staged.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True,
                        help="Directory populated by gh run download for one wheel workflow run")
    parser.add_argument("--output", type=Path, required=True, help="New candidate directory")
    parser.add_argument("--revision", required=True, help="Source producer's Git revision")
    parser.add_argument("--run-url", required=True, help="Source producer's workflow run")
    args = parser.parse_args()
    check(ROOT)
    try:
        build_bundle(args.artifacts, args.output, revision=args.revision, run_url=args.run_url)
    except (ValueError, OSError, zipfile.BadZipFile, tarfile.ReadError) as error:
        parser.error(str(error))
    print(args.output)
