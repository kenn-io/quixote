"""Tests for scripts/check_use_after_move.py."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts/check_use_after_move.py"


def load_module():
    spec = importlib.util.spec_from_file_location("check_use_after_move", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_compiled_units_restricts_to_src_and_python(tmp_path):
    mod = load_module()
    root = tmp_path / "repo"
    build = root / "build"
    build.mkdir(parents=True)
    for rel in (
        "src/a.cc",
        "python/bindings/mod.cc",
        "tests/native/foo_test.cc",
        "build/_nanobind/src/nb_internals.cpp",
        "third_party/x/y.cc",
    ):
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("", encoding="utf-8")

    db = [
        {"directory": str(build), "command": "g++ -c a.cc", "file": str(root / "src/a.cc")},
        {"directory": str(build), "command": "g++ -c a.cc", "file": str(root / "src/a.cc")},
        {"directory": str(build), "command": "g++ -c mod.cc", "file": str(root / "python/bindings/mod.cc")},
        {"directory": str(build), "command": "g++ -c foo_test.cc", "file": str(root / "tests/native/foo_test.cc")},
        {"directory": str(build), "command": "g++ -c nb.cpp", "file": str(root / "build/_nanobind/src/nb_internals.cpp")},
        {"directory": str(build), "command": "g++ -c y.cc", "file": str(root / "third_party/x/y.cc")},
    ]
    (build / "compile_commands.json").write_text(json.dumps(db), encoding="utf-8")

    units = mod.compiled_units(build, root)
    assert units == sorted([(root / "src/a.cc").resolve(), (root / "python/bindings/mod.cc").resolve()])


def test_select_targets_maps_changed_header_to_sibling_and_includers(tmp_path):
    mod = load_module()
    root = tmp_path / "repo"
    (root / "src/sub").mkdir(parents=True)
    header = root / "src/sub/foo.h"
    sibling = root / "src/sub/foo.cc"
    user = root / "src/bar.cc"
    unrelated = root / "src/other.cc"
    header.write_text("int f();\n", encoding="utf-8")
    sibling.write_text('#include "sub/foo.h"\n', encoding="utf-8")
    user.write_text('#include "sub/foo.h"\n', encoding="utf-8")
    unrelated.write_text('#include <vector>\n', encoding="utf-8")

    units = sorted([sibling.resolve(), user.resolve(), unrelated.resolve()])
    targets, headers = mod.select_targets([header], units, root)
    assert targets == sorted([sibling.resolve(), user.resolve()])
    assert headers == [header.resolve()]


def test_cli_reports_failure_and_passes_header_filter(tmp_path):
    build = tmp_path / "build"
    build.mkdir()
    src_a = REPO_ROOT / "src/expression.cc"
    header = REPO_ROOT / "src/grouping.h"
    db = [
        {"directory": str(build), "command": "g++ -c expression.cc", "file": str(src_a)},
        {"directory": str(build), "command": "g++ -c grouping.cc", "file": str(REPO_ROOT / "src/grouping.cc")},
    ]
    (build / "compile_commands.json").write_text(json.dumps(db), encoding="utf-8")

    recorded = tmp_path / "argv.json"
    fake = tmp_path / "fake-clang-tidy"
    fake.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        f"open({str(recorded)!r}, 'w').write(json.dumps(sys.argv[1:]))\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)

    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--build-dir", str(build), "--clang-tidy", str(fake), str(header)],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1
    argv = json.loads(recorded.read_text(encoding="utf-8"))
    assert "-checks=-*,bugprone-use-after-move" in argv
    assert "-warnings-as-errors=bugprone-use-after-move" in argv
    filters = [arg.split("=", 1)[1] for arg in argv if arg.startswith("-header-filter=")]
    assert len(filters) == 1
    assert re.search(filters[0], str(header.resolve()))
    assert not re.search(filters[0], str((REPO_ROOT / "src/expression.h").resolve()))


def test_real_clang_tidy_catches_unsequenced_move_and_accepts_reassignment(tmp_path):
    clang_tidy = shutil.which("clang-tidy")
    compiler = shutil.which("g++") or shutil.which("clang++")
    if not clang_tidy or not compiler:
        pytest.skip("clang-tidy or C++ compiler not on PATH")

    mod = load_module()
    bad = tmp_path / "bad.cc"
    good = tmp_path / "good.cc"
    bad.write_text(
        "#include <utility>\n"
        "struct Val { int type; };\n"
        "Val Coerce(Val v, int t) { v.type = t; return v; }\n"
        "Val f(Val v) { return Coerce(std::move(v), v.type); }\n",
        encoding="utf-8",
    )
    good.write_text(
        "#include <utility>\n"
        "struct Val { int type; };\n"
        "Val Coerce(Val v, int t) { v.type = t; return v; }\n"
        "Val f(Val v) { int t = v.type; v = Coerce(std::move(v), t); return v; }\n",
        encoding="utf-8",
    )
    db = [
        {"directory": str(tmp_path), "command": f"{compiler} -std=c++20 -c {bad}", "file": str(bad)},
        {"directory": str(tmp_path), "command": f"{compiler} -std=c++20 -c {good}", "file": str(good)},
    ]
    (tmp_path / "compile_commands.json").write_text(json.dumps(db), encoding="utf-8")

    bad_res = subprocess.run(mod.build_command(clang_tidy, tmp_path, bad, []), capture_output=True, text=True)
    assert bad_res.returncode != 0
    assert "bugprone-use-after-move" in (bad_res.stdout + bad_res.stderr)

    good_res = subprocess.run(mod.build_command(clang_tidy, tmp_path, good, []), capture_output=True, text=True)
    assert good_res.returncode == 0, good_res.stdout + good_res.stderr
