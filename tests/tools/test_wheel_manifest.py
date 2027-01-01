"""Release collection verifies real wheel bytes against execution receipts."""
import ast
import hashlib
import importlib.util
import io
import itertools
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
from xml.sax.saxutils import quoteattr
import zipfile

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _load_manifest_tool():
    script = ROOT / "scripts/wheel_manifest.py"
    spec = importlib.util.spec_from_file_location("wheel_manifest", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def manifest_tool():
    return _load_manifest_tool()


@pytest.fixture
def capture_case(candidates, tmp_path):
    _, wheels = candidates
    source = next(wheels.glob("*cp311*manylinux*x86_64.whl"))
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


ALL_TESTS = tuple(sorted(path.stem for path in (ROOT / "tests/python").glob("test_*.py")))


def wheel_junit(platform, *, classname_prefix="", extra_skips=(), drop_skips=(), modules=ALL_TESTS):
    """The report of a run in which one test of each module passes."""
    expected = _load_manifest_tool().EXPECTED_SKIPS[platform]
    skips = [entry for entry in sorted(expected) if entry not in set(drop_skips) and entry[0] in modules]
    skips.extend(extra_skips)
    cases = "".join(f'<testcase classname="{classname_prefix}{module}" name="test_collect"/>' for module in modules)
    for module_name, case_name, reason in skips:
        cases += (
            f'<testcase classname={quoteattr(classname_prefix + module_name)} '
            f'name={quoteattr(case_name)}>'
            f'<skipped message={quoteattr(reason)}/></testcase>'
        )
    skipped = len(skips)
    return (f'<testsuites><testsuite tests="{len(modules) + skipped}" errors="0" failures="0" skipped="{skipped}">'
            f'{cases}</testsuite></testsuites>').encode()


@pytest.mark.parametrize(("platform", "original", "substitution"), [
    ("darwin", b"_once[4]", b"_once[1]"),
    ("darwin", b"Linux read accounting", b"failed to load fixture"),
    ("windows", b"requires a file descriptor directory", b"unexpected failure"),
    ("linux", b'test_collect"/>', b'test_collect"><skipped/></testcase>'),
])
def test_wheel_checks_reject_unexpected_skips(manifest_tool, tmp_path, platform, original, substitution):
    path = tmp_path / "checks.xml"
    baseline = wheel_junit(platform)
    mutated = baseline.replace(original, substitution)
    assert mutated != baseline
    path.write_bytes(mutated)
    with pytest.raises(ValueError, match="unexpected JUnit skips"):
        manifest_tool.validate_checks(path, platform=platform)


def test_wheel_checks_reject_extra_and_missing_vortex_skips(manifest_tool, tmp_path):
    extra = ("test_vortex", "test_unlisted_vortex_case", "requires the optional Vortex component")
    extra_path = tmp_path / "extra.xml"
    extra_path.write_bytes(wheel_junit("linux", extra_skips=[extra]))
    with pytest.raises(ValueError, match="unexpected JUnit skips.*test_unlisted_vortex_case"):
        manifest_tool.validate_checks(extra_path, platform="linux")

    dropped = ("test_vortex", "test_late_topk_vortex", "requires the optional Vortex component")
    missing_path = tmp_path / "missing.xml"
    missing_path.write_bytes(wheel_junit("linux", drop_skips=[dropped]))
    with pytest.raises(ValueError, match="unexpected JUnit skips.*test_late_topk_vortex"):
        manifest_tool.validate_checks(missing_path, platform="linux")


def test_one_wheel_runs_all_tests_and_the_others_those_of_the_binding(manifest_tool, tmp_path):
    binding = manifest_tool.BINDING_TESTS
    assert list(binding) == sorted(set(binding)) and set(binding) < set(ALL_TESTS)
    path = tmp_path / "checks.xml"
    for platform in manifest_tool.EXPECTED_SKIPS:
        for abi, modules, others in [("cp311", ALL_TESTS, binding), ("cp312", binding, ALL_TESTS)]:
            path.write_bytes(wheel_junit(platform, classname_prefix="tests.python.", modules=modules))
            counts = manifest_tool.validate_checks(path, platform=platform, abi=abi)
            assert counts["tests"] - counts["skipped"] == len(modules)
            for wrong in others, modules[1:]:
                path.write_bytes(wheel_junit(platform, modules=wrong))
                with pytest.raises(ValueError, match="other test files ran than expected"):
                    manifest_tool.validate_checks(path, platform=platform, abi=abi)


def test_the_binding_tests_use_every_public_name(manifest_tool):
    """Each version of Python compiles its own binding, so each has to call all of it."""
    public = set()
    for node in ast.walk(ast.parse((ROOT / "python/quixote/__init__.pyi").read_text(encoding="utf-8"))):
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and not node.name.startswith("_"):
            public.add(node.name)
        if isinstance(node, ast.FunctionDef):
            public.update(f"{argument.arg}=" for argument in node.args.kwonlyargs)
    used = set()
    for name in manifest_tool.BINDING_TESTS:
        for node in ast.walk(ast.parse((ROOT / f"tests/python/{name}.py").read_text(encoding="utf-8"))):
            if isinstance(node, ast.Attribute):
                used.add(node.attr)
            elif isinstance(node, ast.keyword):
                used.add(f"{node.arg}=")
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                used.add(node.value)  # For tests that go through a list of names with getattr().
    # The wheels are built without Vortex.
    missing = public - used - {"scan_vortex", "sink_vortex"}
    assert not missing, (f"no quick test uses {sorted(missing)}: add one to tests/python/test_binding_calls.py, "
                         "or its file to BINDING_TESTS in scripts/wheel_manifest.py if that takes no longer than a second")


def test_the_driver_of_windows_is_compared_without_the_time_of_the_build(manifest_tool, tmp_path):
    def digest(data):
        with zipfile.ZipFile(tmp_path / "wheel.zip", "w") as archive:
            archive.writestr("quixote/quixote_adbc.dll", data)
        with zipfile.ZipFile(tmp_path / "wheel.zip") as archive:
            return manifest_tool.driver_digest(archive)

    def library(stamp, code):
        header = b"MZ" + bytes(0x3A) + (0x40).to_bytes(4, "little")
        return header + b"PE\0\0" + bytes(4) + stamp.to_bytes(4, "little") + code

    assert digest(library(1, b"engine")) == digest(library(2, b"engine"))
    assert digest(library(1, b"engine")) != digest(library(1, b"Engine"))


def test_cli_validate_checks(tmp_path):
    script = ROOT / "scripts/wheel_manifest.py"
    valid = tmp_path / "valid.xml"
    valid.write_bytes(wheel_junit("linux", classname_prefix="tests.python."))
    ok = subprocess.run(
        [sys.executable, str(script), "--validate-checks", str(valid), "--platform", "linux"],
        capture_output=True, text=True, check=False,
    )
    assert ok.returncode == 0, ok.stderr

    extra = ("test_vortex", "test_unlisted_vortex_case", "requires the optional Vortex component")
    invalid = tmp_path / "invalid.xml"
    invalid.write_bytes(wheel_junit("linux", classname_prefix="tests.python.", extra_skips=[extra]))
    bad = subprocess.run(
        [sys.executable, str(script), "--validate-checks", str(invalid), "--platform", "linux"],
        capture_output=True, text=True, check=False,
    )
    assert bad.returncode == 2
    assert "unexpected JUnit skips" in bad.stderr
    assert "test_unlisted_vortex_case" in bad.stderr


def _extract_skipif_call(node):
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "skipif":
        assert len(node.args) == 1 and not isinstance(node.args[0], ast.Starred), (
            f"skipif call must take one positional condition: {ast.unparse(node)}"
        )
        reason = None
        for keyword in node.keywords:
            assert keyword.arg == "reason", f"unsupported skipif keyword {keyword.arg!r}: {ast.unparse(node)}"
            assert isinstance(keyword.value, ast.Constant), f"non-literal skipif reason: {ast.unparse(node)}"
            reason = keyword.value.value
        assert isinstance(reason, str) and reason, f"skipif call without literal reason: {ast.unparse(node)}"
        return node.args[0], reason
    return None


def _extract_marks(expr, aliases, seen_calls):
    marks = []
    if isinstance(expr, (ast.List, ast.Tuple)):
        for element in expr.elts:
            marks.extend(_extract_marks(element, aliases, seen_calls))
        return marks
    if isinstance(expr, ast.Name) and expr.id in aliases:
        alias_call, extracted = aliases[expr.id]
        seen_calls.add(alias_call)
        return [extracted]
    extracted = _extract_skipif_call(expr)
    if extracted is not None:
        seen_calls.add(expr)
        return [extracted]
    return marks


_SKIPIF_PLATFORMS = {
    "not os.environ.get('QUIXOTE_TEST_PARQUET')": set(),
    "not os.getenv('QUIXOTE_TEST_PARQUET')": set(),
    "os.environ.get('QUIXOTE_TEST_PARQUET') != '1'": set(),
    "bool(os.environ.get('QUIXOTE_TEST_VORTEX'))": set(),
    "not os.environ.get('QUIXOTE_TEST_VORTEX')": {"linux", "darwin", "windows"},
    "sys.platform != 'linux'": {"darwin", "windows"},
    "not os.path.exists('/proc/self/io')": {"darwin", "windows"},
    "sys.platform == 'win32'": {"windows"},
    "not hasattr(os, 'fork')": {"windows"},
    "not (os.path.isdir('/proc/self/fd') or os.path.isdir('/dev/fd'))": {"windows"},
}


def _platforms_for_skipif(condition):
    src = ast.unparse(condition)
    if src not in _SKIPIF_PLATFORMS:
        raise AssertionError(f"unclassified skipif condition in tests/python: {src}")
    return _SKIPIF_PLATFORMS[src]


def _extract_parametrize(dec, aliases, seen_calls):
    if not (
        isinstance(dec, ast.Call)
        and isinstance(dec.func, ast.Attribute)
        and dec.func.attr == "parametrize"
    ):
        return None
    assert (
        len(dec.args) == 2
        and not any(isinstance(arg, ast.Starred) for arg in dec.args)
        and isinstance(dec.args[1], (ast.List, ast.Tuple))
    ), f"unsupported parametrize expression: {ast.unparse(dec)}"
    explicit_ids = None
    for keyword in dec.keywords:
        if keyword.arg == "ids":
            explicit_ids = ast.literal_eval(keyword.value)
            assert explicit_ids is None or (
                isinstance(explicit_ids, (list, tuple))
                and len(explicit_ids) == len(dec.args[1].elts)
                and all(isinstance(item, str) for item in explicit_ids)
            ), f"unsupported parametrize ids: {ast.unparse(dec)}"
        elif keyword.arg not in {"argnames", "argvalues"}:
            raise AssertionError(f"unsupported parametrize keyword {keyword.arg!r}: {ast.unparse(dec)}")
    items = []
    for index, element in enumerate(dec.args[1].elts):
        if (
            isinstance(element, ast.Call)
            and isinstance(element.func, ast.Attribute)
            and element.func.attr == "param"
        ):
            assert not any(isinstance(arg, ast.Starred) for arg in element.args), (
                f"unsupported pytest.param args: {ast.unparse(element)}"
            )
            values = [ast.literal_eval(arg) for arg in element.args]
            marks = []
            custom_id = None
            for keyword in element.keywords:
                if keyword.arg == "marks":
                    marks.extend(_extract_marks(keyword.value, aliases, seen_calls))
                elif keyword.arg == "id":
                    assert isinstance(keyword.value, ast.Constant) and (
                        keyword.value.value is None or isinstance(keyword.value.value, str)
                    ), f"unsupported pytest.param id: {ast.unparse(element)}"
                    custom_id = keyword.value.value
                else:
                    raise AssertionError(f"unsupported pytest.param keyword {keyword.arg!r}")
            if custom_id is not None:
                param_id = custom_id
            elif explicit_ids is not None:
                param_id = explicit_ids[index]
            else:
                param_id = "-".join(map(str, values))
            items.append((param_id, marks))
        else:
            value = ast.literal_eval(element)
            if explicit_ids is not None:
                param_id = explicit_ids[index]
            else:
                param_id = "-".join(map(str, value)) if isinstance(value, tuple) else str(value)
            items.append((param_id, []))
    return items


def _collect_python_test_skipifs():
    by_platform = {"linux": set(), "darwin": set(), "windows": set()}
    for path in sorted((ROOT / "tests/python").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        module_name = path.stem
        all_skipifs = {
            node for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "skipif"
        }
        seen_calls = set()
        aliases = {}
        module_skipifs = []
        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            for target in node.targets:
                if not isinstance(target, ast.Name):
                    continue
                if target.id == "pytestmark":
                    module_skipifs.extend(_extract_marks(node.value, aliases, seen_calls))
                else:
                    extracted = _extract_skipif_call(node.value)
                    if extracted is not None:
                        aliases[target.id] = (node.value, extracted)

        for node in tree.body:
            if not (isinstance(node, ast.FunctionDef) and node.name.startswith("test_")):
                continue
            fn_skipifs = list(module_skipifs)
            param_dims = []
            for dec in node.decorator_list:
                fn_skipifs.extend(_extract_marks(dec, aliases, seen_calls))
            has_active_skipif = any(_platforms_for_skipif(cond) for cond, _ in fn_skipifs)
            param_marks_present = any(
                sub in all_skipifs or (isinstance(sub, ast.Name) and sub.id in aliases)
                for dec in node.decorator_list
                for sub in ast.walk(dec)
                if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute) and dec.func.attr == "parametrize"
            )
            if has_active_skipif or param_marks_present:
                for dec in reversed(node.decorator_list):
                    extracted_dim = _extract_parametrize(dec, aliases, seen_calls)
                    if extracted_dim is not None:
                        param_dims.append(extracted_dim)
            else:
                for dec in node.decorator_list:
                    for sub in ast.walk(dec):
                        if sub in all_skipifs:
                            seen_calls.add(sub)
                        elif isinstance(sub, ast.Name) and sub.id in aliases:
                            seen_calls.add(aliases[sub.id][0])

            combos = itertools.product(*param_dims) if param_dims else [()]
            for combo in combos:
                ids = [param_id for param_id, _ in combo]
                case_name = f"{node.name}[{'-'.join(ids)}]" if ids else node.name
                marks = list(fn_skipifs)
                for _, item_marks in combo:
                    marks.extend(item_marks)
                for condition, reason in marks:
                    for platform in _platforms_for_skipif(condition):
                        by_platform[platform].add((module_name, case_name, reason))

        unseen = all_skipifs - seen_calls
        assert not unseen, (
            f"unhandled skipif call(s) in {path.name}: {[ast.unparse(call) for call in unseen]}"
        )
    return by_platform


def test_expected_skips_match_python_test_skipifs(manifest_tool):
    source_skips = _collect_python_test_skipifs()
    for platform, expected in source_skips.items():
        assert manifest_tool.EXPECTED_SKIPS[platform] == expected, (
            f"{platform} EXPECTED_SKIPS drifted from tests/python"
        )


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
    expected_skips = _load_manifest_tool().EXPECTED_SKIPS
    for platform in ["manylinux_2_28_x86_64", "manylinux_2_28_aarch64", "macosx_15_0_arm64", "win_amd64"]:
        platform_os = (
            "darwin" if platform.startswith("macosx")
            else "windows" if platform.startswith("win_")
            else "linux"
        )
        for minor in range(11, 16):
            abi = f"cp3{minor}"
            modules = ALL_TESTS if minor == 11 else _load_manifest_tool().BINDING_TESTS
            skipped_count = len([skip for skip in expected_skips[platform_os] if skip[0] in modules])
            payload = f"native fixture {platform} {abi}".encode()
            wheel = wheels / f"quixote_engine-0.1.0a1-{abi}-{abi}-{platform}.whl"
            module_name = f"_native.{abi}-win_amd64.pyd" if platform_os == "windows" else "_native.so"
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr(f"quixote/{module_name}", payload)
                archive.writestr("quixote/__init__.pyi", "class Query: ...")
                archive.writestr("quixote/py.typed", "")
                if platform_os == "windows":
                    archive.writestr("quixote/quixote_adbc.dll", "fixture driver")
                for name in ["adbc-LICENSE.txt", "adbc-NOTICE.txt", "arrow-LICENSE.txt", "arrow-NOTICE.txt",
                             "nanoarrow-LICENSE.txt", "nanoarrow-NOTICE.txt",
                             "nanobind.txt", "thrift-LICENSE.txt", "thrift-NOTICE.txt", "zstd-LICENSE.txt",
                             "brotli-LICENSE.txt", "unicode-LICENSE.txt"]:
                    if name == getattr(request, "param", None) and minor == 11 and platform.startswith("macosx"):
                        continue
                    archive.writestr("quixote/licenses/" + name, "fixture license")
                prefix = "quixote_engine-0.1.0a1.dist-info/"
                archive.writestr(prefix + "METADATA", "Name: quixote-engine\nVersion: 0.1.0a1\nRequires-Python: >=3.11\n")
                archive.writestr(prefix + "WHEEL", f"Wheel-Version: 1.0\nTag: {abi}-{abi}-{platform}\n")
                for name in ["LICENSE", "NOTICE"]:
                    archive.writestr(prefix + "licenses/" + name, "fixture notice")
            directory = wheels / "evidence" / f"{abi}-{platform_os}{'-aarch64' if platform.endswith('aarch64') else ''}"
            directory.mkdir(parents=True)
            reports = {
                "CMakeCache.txt": b"CMAKE_CXX_FLAGS:STRING=-O3\n",
                "build.ninja": b"build _native.so: LINK native.o\n",
                "rules.ninja": b"rule LINK\n",
                "checks.xml": wheel_junit(platform_os, modules=modules),
            }
            for name, data in reports.items():
                (directory / name).write_bytes(data)
            (directory / "artifact.json").write_text(json.dumps(dict(
                outcome="passed", wheel=dict(name=wheel.name, sha256=hashlib.sha256(wheel.read_bytes()).hexdigest()),
                module=dict(name=module_name, sha256=hashlib.sha256(payload).hexdigest()), engine=f"fixture engine of {platform}",
                reports={name: hashlib.sha256(data).hexdigest() for name, data in reports.items()})))
            records.append(dict(version="0.1.0a1", python=f"3.{minor}.0 fixture",
                                module_sha256=hashlib.sha256(payload).hexdigest(),
                                checks=dict(tests=len(modules) + skipped_count, errors=0, failures=0,
                                            skipped=skipped_count)))
    source_record = "QUIXOTE_WHEEL_SOURCE " + json.dumps(dict(
        name=source.name, sha256=hashlib.sha256(source.read_bytes()).hexdigest()))
    (wheels / "build.log").write_text("\n".join([
        source_record, source_record, source_record, source_record,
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
    assert len(result["cells"]) == 20
    assert {cell["platform"] for cell in result["cells"]} == {
        "manylinux_2_28_x86_64", "manylinux_2_28_aarch64", "macosx_15_0_arm64", "win_amd64",
    }
    assert result["source"]["sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()


@pytest.mark.parametrize("candidates", ["unicode-LICENSE.txt", "adbc-NOTICE.txt"], indirect=True)
def test_manifest_rejects_wheel_missing_unicode_license(candidates, manifest_tool, tmp_path):
    source, wheels = candidates
    with pytest.raises(ValueError, match="wheel is missing stubs/notices"):
        manifest_tool.write_manifest(source, wheels, tmp_path / "manifest.json")


@pytest.mark.parametrize("engine", ["of another build", None])
def test_manifest_rejects_a_wheel_with_another_engine(candidates, manifest_tool, tmp_path, engine):
    source, wheels = candidates
    path = wheels / "evidence/cp313-linux/artifact.json"
    path.write_text(json.dumps(json.loads(path.read_text()) | {"engine": engine}))
    with pytest.raises(ValueError, match="cp313.*another engine"):
        manifest_tool.write_manifest(source, wheels, tmp_path / "manifest.json")


def test_manifest_rejects_a_windows_wheel_with_another_driver(candidates, manifest_tool, tmp_path):
    source, wheels = candidates
    wheel, = wheels.glob("*cp313*win_amd64.whl")
    with zipfile.ZipFile(wheel) as archive:
        contents = {name: archive.read(name) for name in archive.namelist()}
    contents["quixote/quixote_adbc.dll"] += b" of another build"
    with zipfile.ZipFile(wheel, "w") as archive:
        for name, payload in contents.items():
            archive.writestr(name, payload)
    path = wheels / "evidence/cp313-windows/artifact.json"
    record = json.loads(path.read_text())
    record["wheel"]["sha256"] = hashlib.sha256(wheel.read_bytes()).hexdigest()
    path.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="cp313.*another engine"):
        manifest_tool.write_manifest(source, wheels, tmp_path / "manifest.json")


def test_the_engine_of_two_builds_is_the_same_if_only_the_binding_differs(manifest_tool, tmp_path):
    def build(name, **objects):
        for target, payload in objects.items():
            path = tmp_path / name / "CMakeFiles" / f"{target}.dir" / "src" / "a.cc.o"
            path.parent.mkdir(parents=True)
            path.write_text(payload)
        return manifest_tool.engine_digest(tmp_path / name)
    first = build("cp313", quixote_core="engine", quixote_parquet="files", _native="binding of 3.13")
    assert first == build("cp314", quixote_core="engine", quixote_parquet="files", _native="binding of 3.14")
    assert first != build("changed", quixote_core="another", quixote_parquet="files", _native="binding of 3.13")
    assert build("nothing", _native="binding") is None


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
            expected_tests = len(ALL_TESTS) + len(module.EXPECTED_SKIPS["linux"])
            original = (directory / "checks.xml").read_bytes()
            data = original.replace(
                f'tests="{expected_tests}"'.encode(),
                f'tests="{expected_tests + 3}"'.encode(),
            )
            assert data != original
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
