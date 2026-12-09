"""Release collection verifies real wheel bytes against execution receipts."""
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import shutil
import tarfile
import zipfile

import pytest


@pytest.fixture
def manifest_tool():
    script = Path(__file__).resolve().parents[2] / "scripts/wheel_manifest.py"
    spec = importlib.util.spec_from_file_location("wheel_manifest", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def capture_case(candidates, tmp_path):
    _, wheels = candidates
    source = next(wheels.glob("*cp311*manylinux*.whl"))
    host = tmp_path / "host"
    host.mkdir()
    wheel = host / source.name
    shutil.copy2(source, wheel)
    with zipfile.ZipFile(wheel) as archive:
        payload = archive.read("quixote/_native.so")
    module = tmp_path / "_native.so"
    module.write_bytes(payload)
    build = tmp_path / "build"
    (build / "CMakeFiles").mkdir(parents=True)
    (build / "CMakeCache.txt").write_bytes(b"CMAKE_CXX_FLAGS:STRING=-O3\n")
    (build / "build.ninja").write_bytes(b"build _native.so: LINK native.o\n")
    (build / "CMakeFiles/rules.ninja").write_bytes(b"rule LINK\n")
    checks = tmp_path / "checks.xml"
    checks.write_bytes(wheel_junit("linux"))
    return host, wheel, module, build, checks


def test_failed_check_keeps_images_and_reports(capture_case, manifest_tool):
    host, wheel, module, build, checks = capture_case
    root = host / "evidence"
    directory = manifest_tool.capture_artifacts(root, wheel, build, outcome="running")
    manifest_tool.capture_artifacts(root, wheel, build, outcome="failed",
                                    module_path=module, checks_path=checks, error="pytest returned 1")
    assert (directory / wheel.name).read_bytes() == wheel.read_bytes()
    assert (directory / "_native.so").read_bytes() == module.read_bytes()
    assert (directory / "checks.xml").read_bytes() == checks.read_bytes()
    assert (directory / "CMakeCache.txt").read_bytes() == b"CMAKE_CXX_FLAGS:STRING=-O3\n"
    assert json.loads((directory / "artifact.json").read_text())["outcome"] == "failed"
    with pytest.raises(ValueError):
        manifest_tool.retire_images(host)
    assert (directory / wheel.name).is_file()
    assert (directory / "_native.so").is_file()


def test_passed_images_retire_only_after_matching_the_canonical_wheel(capture_case, manifest_tool):
    host, wheel, module, build, checks = capture_case
    built = manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="built")
    directory = manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="running")
    manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="passed",
                                    module_path=module, checks_path=checks)
    original = wheel.read_bytes()
    wheel.write_bytes(b"different wheel")
    with pytest.raises(ValueError):
        manifest_tool.retire_images(host)
    assert (directory / wheel.name).is_file()
    wheel.write_bytes(original)
    manifest_tool.retire_images(host)
    assert wheel.read_bytes() == original
    assert not (directory / wheel.name).exists()
    assert not (directory / module.name).exists()
    assert not (built / wheel.name).exists()
    assert json.loads((built / "artifact.json").read_text())["canonical_module"]["sha256"] == hashlib.sha256(module.read_bytes()).hexdigest()
    assert json.loads((directory / "artifact.json").read_text())["module"]["sha256"] == hashlib.sha256(module.read_bytes()).hexdigest()
    assert (directory / "checks.xml").is_file()


def test_repair_failure_keeps_pre_repair_images(capture_case, manifest_tool):
    host, wheel, _, build, _ = capture_case
    directory = manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="built")
    with pytest.raises(ValueError):
        manifest_tool.retire_images(host)
    assert (directory / wheel.name).read_bytes() == wheel.read_bytes()
    assert (directory / "build.ninja").read_bytes() == b"build _native.so: LINK native.o\n"


def test_retirement_replaces_a_read_only_container_receipt(capture_case, manifest_tool):
    host, wheel, module, build, checks = capture_case
    built = manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="built")
    manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="running")
    manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="passed",
                                    module_path=module, checks_path=checks)
    (built / "artifact.json").chmod(0o444)
    manifest_tool.retire_images(host)
    assert json.loads((built / "artifact.json").read_text())["canonical_module"]["sha256"] == hashlib.sha256(module.read_bytes()).hexdigest()
    assert wheel.is_file()


def wheel_junit(platform):
    cases = '<testcase classname="test_query" name="test_collect"/>'
    skipped = 0
    for name in (
        "test_round_trip_pyarrow_table",
        "test_columns_and_filter",
        "test_sql_read_vortex_and_copy",
        "test_overwrite_rule",
        "test_pathlike_and_list",
        "test_sql_tables_accept_vortex_directories",
        "test_late_topk_vortex",
    ):
        cases += (
            f'<testcase classname="test_vortex" name="{name}">'
            '<skipped message="requires the optional Vortex component"/></testcase>'
        )
        skipped += 1
    if platform in {"darwin", "windows"}:
        cases += (
            '<testcase classname="test_paths" name="test_pathlike_surrogateescaped_filename">'
            '<skipped message="Linux filesystem byte-name support"/></testcase>'
        )
        for workers in [1, 4]:
            cases += (
                f'<testcase classname="test_parquet" name="test_grouped_semi_join_reads_shared_columns_once[{workers}]">'
                '<skipped message="Linux read accounting"/></testcase>'
            )
        skipped += 3
    if platform == "windows":
        cases += (
            '<testcase classname="test_parquet" name="test_grouped_semi_join_reads_each_file_projection[True]">'
            '<skipped message="os.replace cannot replace a file another handle has open on Windows"/></testcase>'
            '<testcase classname="test_parquet" name="test_multi_file_descriptor_lifetime">'
            '<skipped message="requires a file descriptor directory"/></testcase>'
            '<testcase classname="test_ergonomics" name="test_fork_after_default_session_runs_cleanly_in_child">'
            '<skipped message="requires POSIX fork"/></testcase>'
        )
        skipped += 3
        for contexts in (1, 4):
            for cancel_first in (False, True):
                for operation in ("collect", "next", "sink"):
                    cases += (
                        f'<testcase classname="test_cancellation" '
                        f'name="test_sigint_while_python_producer_needs_gil[{contexts}-{cancel_first}-{operation}]">'
                        '<skipped message="sends SIGINT and polls pipes with select(), which are POSIX-only"/></testcase>'
                    )
                    skipped += 1
    return (f'<testsuites><testsuite tests="{1 + skipped}" errors="0" failures="0" skipped="{skipped}">'
            f'{cases}</testsuite></testsuites>').encode()


@pytest.mark.parametrize(("platform", "original", "substitution"), [
    ("darwin", b"_once[4]", b"_once[1]"),
    ("darwin", b"Linux read accounting", b"failed to load fixture"),
    ("windows", b"requires a file descriptor directory", b"unexpected failure"),
    ("linux", b'test_collect"/>', b'test_collect"><skipped/></testcase>'),
])
def test_wheel_checks_reject_unexpected_skips(manifest_tool, tmp_path, platform, original, substitution):
    path = tmp_path / "checks.xml"
    path.write_bytes(wheel_junit(platform).replace(original, substitution))
    with pytest.raises(ValueError, match="unexpected JUnit skips"):
        manifest_tool.validate_checks(path, platform=platform)


def test_windows_pyd_images_retire_against_canonical_wheel(candidates, manifest_tool, tmp_path):
    _, wheels = candidates
    source = next(wheels.glob("*cp311*win_amd64.whl"))
    host = tmp_path / "host"
    host.mkdir()
    wheel = host / source.name
    shutil.copy2(source, wheel)
    with zipfile.ZipFile(wheel) as archive:
        payload = archive.read("quixote/_native.cp311-win_amd64.pyd")
    module = tmp_path / "_native.cp311-win_amd64.pyd"
    module.write_bytes(payload)
    build = tmp_path / "build"
    (build / "CMakeFiles").mkdir(parents=True)
    (build / "CMakeCache.txt").write_bytes(b"CMAKE_CXX_COMPILER:FILEPATH=clang-cl\n")
    (build / "build.ninja").write_bytes(b"build _native.pyd: LINK native.obj\n")
    (build / "CMakeFiles/rules.ninja").write_bytes(b"rule LINK\n")
    checks = tmp_path / "checks.xml"
    checks.write_bytes(wheel_junit("windows"))
    built = manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="built")
    directory = manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="running")
    manifest_tool.capture_artifacts(host / "evidence", wheel, build, outcome="passed",
                                    module_path=module, checks_path=checks)
    manifest_tool.retire_images(host)
    assert wheel.is_file()
    assert not (directory / wheel.name).exists()
    assert not (directory / module.name).exists()
    assert not (built / wheel.name).exists()
    assert json.loads((built / "artifact.json").read_text())["canonical_module"]["member"] == "quixote/_native.cp311-win_amd64.pyd"


@pytest.fixture
def candidates(tmp_path, request):
    source = tmp_path / "quixote_engine-0.1.0a1.tar.gz"
    project = b'[project]\nname="quixote-engine"\nversion="0.1.0a1"\nrequires-python=">=3.11"\n'
    with tarfile.open(source, "w:gz") as archive:
        files = {"pyproject.toml": project, "LICENSE": b"fixture license",
                 "NOTICE": b"fixture notice",
                 "docs/release-bundle.md": b"Install instructions from this source archive",
                 "docs/user/changelog.md": b"## Unreleased\n\n## 0.1.0a1\n\n- Changes from this source archive\n",
                 "examples/getting_started.py": b"print('quickstart')\n",
                 "examples/parquet_roundtrip.py": b"print('roundtrip')\n",
                 "examples/cpp/main.cc": b"int main() {}\n",
                 "tests/fixtures/tpch_q6.parquet": b"fixture parquet"}
        for name, data in files.items():
            member = tarfile.TarInfo("quixote_engine-0.1.0a1/" + name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    records = []
    for platform in ["manylinux_2_28_x86_64", "macosx_15_0_arm64", "win_amd64"]:
        platform_os = (
            "darwin" if platform.startswith("macosx")
            else "windows" if platform.startswith("win_")
            else "linux"
        )
        skipped_count = {"linux": 7, "darwin": 10, "windows": 25}[platform_os]
        for minor in range(11, 15):
            abi = f"cp3{minor}"
            payload = f"native fixture {platform} {abi}".encode()
            wheel = wheels / f"quixote_engine-0.1.0a1-{abi}-{abi}-{platform}.whl"
            module_name = f"_native.{abi}-win_amd64.pyd" if platform_os == "windows" else "_native.so"
            driver = (
                "libquixote_adbc.dylib" if platform_os == "darwin"
                else "quixote_adbc.dll" if platform_os == "windows"
                else "libquixote_adbc.so"
            )
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr(f"quixote/{module_name}", payload)
                archive.writestr("quixote/__init__.pyi", "class Query: ...")
                archive.writestr("quixote/py.typed", "")
                archive.writestr("quixote/" + driver, "fixture driver")
                for name in ["adbc-LICENSE.txt", "adbc-NOTICE.txt", "arrow-LICENSE.txt", "arrow-NOTICE.txt",
                             "nanoarrow-LICENSE.txt", "nanoarrow-NOTICE.txt",
                             "nanobind.txt", "thrift-LICENSE.txt", "thrift-NOTICE.txt", "zstd-LICENSE.txt",
                             "unicode-LICENSE.txt"]:
                    if name == getattr(request, "param", None) and minor == 11 and platform.startswith("macosx"):
                        continue
                    archive.writestr("quixote/licenses/" + name, "fixture license")
                prefix = "quixote_engine-0.1.0a1.dist-info/"
                archive.writestr(prefix + "METADATA", "Name: quixote-engine\nVersion: 0.1.0a1\nRequires-Python: >=3.11\n")
                archive.writestr(prefix + "WHEEL", f"Wheel-Version: 1.0\nTag: {abi}-{abi}-{platform}\n")
                for name in ["LICENSE", "NOTICE"]:
                    archive.writestr(prefix + "licenses/" + name, "fixture notice")
            directory = wheels / "evidence" / f"{abi}-{platform_os}"
            directory.mkdir(parents=True)
            reports = {
                "CMakeCache.txt": b"CMAKE_CXX_FLAGS:STRING=-O3\n",
                "build.ninja": b"build _native.so: LINK native.o\n",
                "rules.ninja": b"rule LINK\n",
                "checks.xml": wheel_junit(platform_os),
            }
            for name, data in reports.items():
                (directory / name).write_bytes(data)
            (directory / "artifact.json").write_text(json.dumps(dict(
                outcome="passed", wheel=dict(name=wheel.name, sha256=hashlib.sha256(wheel.read_bytes()).hexdigest()),
                module=dict(name=module_name, sha256=hashlib.sha256(payload).hexdigest()),
                reports={name: hashlib.sha256(data).hexdigest() for name, data in reports.items()})))
            records.append(dict(version="0.1.0a1", python=f"3.{minor}.0 fixture",
                                module_sha256=hashlib.sha256(payload).hexdigest(),
                                checks=dict(tests=1 + skipped_count, errors=0, failures=0,
                                            skipped=skipped_count)))
    source_record = "QUIXOTE_WHEEL_SOURCE " + json.dumps(dict(
        name=source.name, sha256=hashlib.sha256(source.read_bytes()).hexdigest()))
    (wheels / "build.log").write_text("\n".join([
        source_record, source_record, source_record,
        *["QUIXOTE_WHEEL_INTEROP_OK " + json.dumps(row) for row in records], "",
    ]))
    return source, wheels


def test_manifest_connects_all_cells_to_source_and_tested_bytes(candidates, tmp_path):
    source, wheels = candidates
    script = Path(__file__).resolve().parents[2] / "scripts/wheel_manifest.py"
    spec = importlib.util.spec_from_file_location("wheel_manifest", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    output = tmp_path / "manifest.json"
    module.write_manifest(source, wheels, output)
    result = json.loads(output.read_text())
    assert len(result["cells"]) == 12
    assert {cell["platform"] for cell in result["cells"]} == {
        "manylinux_2_28_x86_64", "macosx_15_0_arm64", "win_amd64",
    }
    assert result["source"]["sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()


@pytest.mark.parametrize("candidates", ["unicode-LICENSE.txt", "adbc-NOTICE.txt"], indirect=True)
def test_manifest_rejects_wheel_missing_unicode_license(candidates, manifest_tool, tmp_path):
    source, wheels = candidates
    with pytest.raises(ValueError, match="wheel is missing stubs/notices"):
        manifest_tool.write_manifest(source, wheels, tmp_path / "manifest.json")


@pytest.mark.parametrize("fault", ["missing", "extra", "hash", "source", "failure", "metadata", "tag",
                                  "artifact-missing", "artifact-failed", "artifact-image", "flags", "junit"])
def test_manifest_rejects_incomplete_or_unqualified_collection(candidates, tmp_path, fault):
    source, wheels = candidates
    script = Path(__file__).resolve().parents[2] / "scripts/wheel_manifest.py"
    spec = importlib.util.spec_from_file_location("wheel_manifest", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    wheel = next(wheels.glob("*.whl"))
    if fault == "missing":
        wheel.unlink()
    elif fault == "extra":
        (wheels / "duplicate").mkdir()
        (wheels / "duplicate" / wheel.name).write_bytes(wheel.read_bytes())
    elif fault in {"metadata", "tag"}:
        with zipfile.ZipFile(wheel) as archive:
            contents = {name: archive.read(name) for name in archive.namelist()}
        suffix = "/METADATA" if fault == "metadata" else "/WHEEL"
        target, = [name for name in contents if name.endswith(suffix)]
        contents[target] = b"Name: wrong\nVersion: 0.1.0a1\n" if fault == "metadata" else b"Tag: cp310-cp310-macosx_11_0_arm64\n"
        with zipfile.ZipFile(wheel, "w") as archive:
            for name, payload in contents.items():
                archive.writestr(name, payload)
    elif fault.startswith("artifact-") or fault in {"flags", "junit"}:
        directory = wheels / "evidence/cp311-linux"
        path = directory / "artifact.json"
        record = json.loads(path.read_text())
        if fault == "artifact-missing":
            path.unlink()
        elif fault == "artifact-failed":
            record["outcome"] = "failed"
            path.write_text(json.dumps(record))
        elif fault == "artifact-image":
            record["module"]["sha256"] = "different module"
            path.write_text(json.dumps(record))
        elif fault == "flags":
            (directory / "CMakeCache.txt").write_bytes(b"different flags")
        else:
            data = (directory / "checks.xml").read_bytes().replace(b'tests="8"', b'tests="11"')
            (directory / "checks.xml").write_bytes(data)
            record["reports"]["checks.xml"] = hashlib.sha256(data).hexdigest()
            path.write_text(json.dumps(record))
    else:
        log = wheels / "build.log"
        text = log.read_text()
        if fault == "hash":
            text = text.replace('"module_sha256": "', '"module_sha256": "wrong', 1)
        elif fault == "source":
            text = text.replace('"sha256": "', '"sha256": "wrong', 1)
        else:
            text = text.replace('"failures": 0', '"failures": 1', 1)
        log.write_text(text)
    output = tmp_path / "manifest.json"
    with pytest.raises(ValueError):
        module.write_manifest(source, wheels, output)
    assert not output.exists()
