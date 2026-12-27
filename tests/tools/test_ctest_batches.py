"""Keep real CTest runs recoverable without retaining every executable."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

RUNNER = Path(__file__).resolve().parents[2] / "scripts/experiment.py"


@pytest.fixture
def batches(tmp_path):
    ctest = shutil.which("ctest")
    if not ctest:
        pytest.skip("CTest is required")
    build = tmp_path / "build"
    build.mkdir()
    (build / "CTestTestfile.cmake").write_text("".join(
        f'add_test({name} "{build / target}")\n'
        for name, target in [("first", "one"), ("again", "one"), ("second", "two"), ("last", "three")]))
    builder = tmp_path / "builder.py"
    builder.write_text('''import pathlib,sys
root=pathlib.Path(sys.argv[1]); target=sys.argv[2]
assert not any((root/'build'/name).exists() for name in ('one','two','three'))
with (root/'built').open('a') as log:log.write(target+'\\n')
program=root/'build'/target
program.write_text('#!'+sys.executable+'\\nimport pathlib,sys\\nr=pathlib.Path('+repr(str(root))+')\\nwith (r/"ran").open("a") as f:f.write('+repr(target+'\\n')+')\\nsys.exit(3 if (r/"fail").exists() and '+repr(target)+'=="two" else 0)\\n')
program.chmod(0o755)
''')
    paths = tmp_path / "paths.toml"
    paths.write_text(f'''[paths]
repo = "{tmp_path}"
build_directory = "{tmp_path}"
work = "{tmp_path}"
ctest = "{ctest}"
''')
    recipe = tmp_path / "recipe.toml"
    recipe.write_text(f'''[ctest]
directory = "$work/build"
build = [{json.dumps(sys.executable)}, "$work/builder.py", "$work"]
reserve_bytes = 1048576
[ctest.targets]
one = ["first", "again"]
two = ["second"]
three = ["last"]
''')
    return tmp_path, recipe, paths


def invoke(recipe, paths, output, *args, small_budget=False, runner=RUNNER):
    entry = [str(runner)]
    if small_budget:
        entry = ["-c", "import sys; sys.path.insert(0, " + repr(str(runner.parent)) + "); "
                 "import experiment; experiment.MAX_BUILD_BYTES=1048576; "
                 "experiment.MIN_FREE_BYTES=0; experiment.main()"]
    return subprocess.run(["uv", "run", "--no-project", "--python", sys.executable,
        "python", *entry, "ctest", str(recipe), "--paths", str(paths),
        "--output", str(output), *args], capture_output=True, text=True, timeout=30)


def interrupt_for_storage(batches, runner=RUNNER):
    work, recipe, paths = batches
    recipe.write_text(recipe.read_text().replace("1048576", "524288"))
    builder = work / "builder.py"
    builder.write_text(builder.read_text() + "\nif target=='one':\n"
                       "    (root/'pressure').write_bytes(bytes(600000))\n")
    recipe.write_text(recipe.read_text() + '\n[inputs]\n"$work/builder.py" = "' +
                      hashlib.sha256(builder.read_bytes()).hexdigest() + '"\n')
    output = work / "interrupted"
    result = invoke(recipe, paths, output, small_budget=True, runner=runner)
    assert result.returncode != 0 and "build budget exceeded" in result.stderr
    assert (work / "built").read_text().splitlines() == ["one"]
    assert (output / "one/prune.json").is_file()
    (work / "pressure").unlink()
    return output


def test_ctest_resumes_after_storage_recovery_without_repeating_tests(batches):
    work, recipe, paths = batches
    output = interrupt_for_storage(batches)
    preserved = {p: p.read_bytes() for p in (output / "one").iterdir()
                 if p.name != "image.tar.zst"}
    result = invoke(recipe, paths, output, "--resume", small_budget=True)
    assert result.returncode == 0, result.stderr
    assert (work / "built").read_text().splitlines() == ["one", "two", "three"]
    assert (work / "ran").read_text().splitlines() == ["one", "one", "two", "three"]
    assert all(p.read_bytes() == body for p, body in preserved.items())
    assert not any((work / "build" / name).exists() for name in ("one", "two", "three"))
    assert json.loads((output / "complete.json").read_text()) == {"targets": 3, "tests": 4}


def test_ctest_qualifies_only_the_declared_filtered_suite(batches):
    work, recipe, paths = batches
    text = recipe.read_text().split('[ctest.targets]')[0]
    recipe.write_text(text.replace('[ctest]', '[ctest]\ninclude_regex="^second$$"') +
                      '[ctest.targets]\ntwo=["second"]\n')
    output = work / 'focused'
    result = invoke(recipe, paths, output)
    assert result.returncode == 0, result.stderr
    assert (work / 'built').read_text().splitlines() == ['two']
    assert (work / 'ran').read_text().splitlines() == ['two']
    assert json.loads((output / 'complete.json').read_text()) == {'targets': 1, 'tests': 1}


@pytest.mark.parametrize("names, complete", [(["first", "sec*"], True), (["first", "other/*", "second"], False), (["f*"], False), (["*", "first"], False)])
def test_a_name_can_stand_for_several_tests(batches, names, complete):
    work, recipe, paths = batches
    (work / "build/CTestTestfile.cmake").write_text(f'add_test(first "{work}/build/one")\nadd_test(second "{work}/build/one")\n')
    recipe.write_text(recipe.read_text().split("[ctest.targets]")[0] + f"[ctest.targets]\none={json.dumps(names)}\n")
    result = invoke(recipe, paths, work / "output")
    if complete:
        assert result.returncode == 0, result.stderr
        assert json.loads((work / "output/complete.json").read_text()) == {"targets": 1, "tests": 2}
    else:
        assert result.returncode != 0 and "registered tests differ from ctest.targets" in result.stderr


def test_all_parts_together_run_each_target_once(batches):
    work, recipe, paths = batches
    for part, targets, tests in (("1/2", ["one", "three"], 3), ("2/2", ["two"], 1)):
        (work / "built").unlink(missing_ok=True)
        output = work / part.replace("/", "of")
        result = invoke(recipe, paths, output, "--part", part)
        assert result.returncode == 0, result.stderr
        assert (work / "built").read_text().splitlines() == targets
        assert json.loads((output / "complete.json").read_text()) == {"targets": len(targets), "tests": tests}
    for part, message in (("3/2", "a number and a count such as 2/3"), ("0/2", "a number and a count"), ("2", "a number and a count"), ("4/4", "part 4/4 has no targets")):
        result = invoke(recipe, paths, work / f"wrong {part.replace('/', 'of')}", "--part", part)
        assert result.returncode != 0 and message in result.stderr
    # Each part looks at all targets, so one that nobody names stops all of them.
    recipe.write_text(recipe.read_text().replace('two = ["second"]\n', ""))
    result = invoke(recipe, paths, work / "forgotten", "--part", "1/2")
    assert result.returncode != 0 and "registered tests differ from ctest.targets" in result.stderr


def test_objects_are_built_together_before_the_first_program(batches):
    work, recipe, paths = batches
    lister = work / "lister.py"
    lister.write_text("import sys\nfor name in sys.argv[1:]: print(name + '.cc', name + '.o', sep='\\n')\n")
    builder = work / "builder.py"
    builder.write_text(builder.read_text().replace("target=sys.argv[2]\n", "target=sys.argv[2]\nif target.endswith('.o'):\n"
                                                   "    (root/'objects').write_text(' '.join(sys.argv[2:])); sys.exit((root/'broken').exists())\n"))
    recipe.write_text(recipe.read_text().replace("reserve_bytes", f'objects = [{json.dumps(sys.executable)}, "$work/lister.py"]\nreserve_bytes'))
    result = invoke(recipe, paths, work / "output", "--part", "1/2")
    assert result.returncode == 0, result.stderr
    assert (work / "objects").read_text() == "one.o three.o" and "2 objects for 2 targets built in" in result.stdout
    assert (work / "built").read_text().splitlines() == ["one", "three"]
    (work / "broken").touch()
    result = invoke(recipe, paths, work / "failed")
    assert result.returncode != 0 and "an object does not build; see " in result.stderr
    assert (work / "built").read_text().splitlines() == ["one", "three"]


def test_ctest_filter_does_not_hide_failure_in_the_selected_suite(batches):
    work, recipe, paths = batches
    text = recipe.read_text().split('[ctest.targets]')[0]
    recipe.write_text(text.replace('[ctest]', '[ctest]\ninclude_regex="^second$$"') +
                      '[ctest.targets]\ntwo=["second"]\n')
    (work / 'fail').touch()
    output = work / 'focused'
    result = invoke(recipe, paths, output)
    assert result.returncode != 0
    assert (work / 'ran').read_text().splitlines() == ['two']
    assert not (output / 'complete.json').exists()


def test_ctest_resume_records_each_runner_revision(batches):
    work, recipe, paths = batches
    tools = work / "tools"
    tools.mkdir()
    runner = tools / "experiment.py"
    for name in ("experiment.py", "workspace.py", "cancellation.py"):
        shutil.copyfile(RUNNER.parent / name, tools / name)
    output = interrupt_for_storage(batches, runner)
    original = json.loads((output / "recipe.json").read_text())
    runner.write_text(runner.read_text() + "\n")
    result = invoke(recipe, paths, output, "--resume", small_budget=True, runner=runner)
    assert result.returncode == 0, result.stderr
    resumed = json.loads((output / "resume-plan-0.json").read_text())
    assert resumed["runner_sha256"] == hashlib.sha256(runner.read_bytes()).hexdigest()
    assert resumed["runner_sha256"] != original["runner_sha256"]
    assert json.loads((output / "recipe.json").read_text()) == original
    assert (work / "built").read_text().splitlines() == ["one", "two", "three"]


@pytest.mark.parametrize("changed", ["recipe", "archive", "receipt", "registration", "properties", "source"])
def test_ctest_resume_rejects_changed_evidence_before_building(batches, changed):
    work, recipe, paths = batches
    output = interrupt_for_storage(batches)
    if changed == "recipe":
        recipe.write_text(recipe.read_text().replace("524288", "524289"))
    elif changed == "archive":
        with (output / "one/image.tar.zst").open("ab") as archive:
            archive.write(b"changed")
    elif changed == "receipt":
        receipt = output / "one/check.json"
        data = json.loads(receipt.read_text())
        data["returncode"] = 3
        receipt.write_text(json.dumps(data))
    elif changed == "registration":
        registration = work / "build/CTestTestfile.cmake"
        registration.write_text(registration.read_text().replace(str(work / "build/one"),
                                                                str(work / "other")))
    elif changed == "properties":
        registration = work / "build/CTestTestfile.cmake"
        registration.write_text(registration.read_text() +
            f'\nset_tests_properties(first PROPERTIES WORKING_DIRECTORY "{work / "missing"}")\n')
    else:
        builder = work / "builder.py"
        builder.write_text(builder.read_text() + "\n")
    result = invoke(recipe, paths, output, "--resume", small_budget=True)
    assert result.returncode != 0
    expected = {"recipe": "resume recipe differs", "archive": "archive hash differs",
                "receipt": "completed target has no successful check",
                "registration": "registered test differs", "properties": "registered test differs",
                "source": "input hash differs"}
    assert expected[changed] in result.stderr
    assert (work / "built").read_text().splitlines() == ["one"]
    assert not (output / "complete.json").exists()


@pytest.mark.parametrize("retained", [[], ["two"]])
def test_ctest_retires_successful_images_except_explicitly_retained_targets(batches, retained):
    work, recipe, paths = batches
    if retained:
        recipe.write_text(recipe.read_text().replace("[ctest.targets]",
            "retain_images = " + json.dumps(retained) + "\n[ctest.targets]"))
    output = work / "qualification"
    result = invoke(recipe, paths, output)
    assert result.returncode == 0, result.stderr
    assert (work / "built").read_text().splitlines() == ["one", "two", "three"]
    assert (work / "ran").read_text().splitlines() == ["one", "one", "two", "three"]
    assert not any((work / "build" / name).exists() for name in ("one", "two", "three"))
    for name in ("one", "two", "three"):
        archive = output / name / "image.tar.zst"
        manifest = json.loads(Path(str(archive) + ".manifest.json").read_text())
        assert set(manifest["members"]) == {name}
        if name in retained:
            assert hashlib.sha256(archive.read_bytes()).hexdigest() == manifest["archive_sha256"]
        else:
            assert not archive.exists()
    retired = json.loads((output / "retired-images.json").read_text())
    assert set(retired) == {"one", "two", "three"} - set(retained)
    for name, record in retired.items():
        manifest = json.loads((output / name / "image.tar.zst.manifest.json").read_text())
        assert record["archive_sha256"] == manifest["archive_sha256"] and record["bytes"] > 0
    assert json.loads((output / "complete.json").read_text()) == {"targets": 3, "tests": 4}


def test_ctest_refuses_unknown_retained_targets_before_building(batches):
    work, recipe, paths = batches
    recipe.write_text(recipe.read_text().replace("[ctest.targets]",
        'retain_images = ["unknown"]\n[ctest.targets]'))
    result = invoke(recipe, paths, work / "unknown-retention")
    assert result.returncode != 0 and "retain_images must name ctest.targets" in result.stderr
    assert not (work / "built").exists()


def test_ctest_stops_after_failure_and_keeps_the_failed_image(batches):
    work, recipe, paths = batches
    (work / "fail").touch()
    output = work / "failed"
    result = invoke(recipe, paths, output)
    assert result.returncode != 0
    assert (work / "built").read_text().splitlines() == ["one", "two"]
    assert not (work / "build/one").exists() and (work / "build/two").is_file()
    assert (output / "one/image.tar.zst").is_file()
    assert not (output / "complete.json").exists()
    failed_image = (work / "build/two").read_bytes()
    resumed = invoke(recipe, paths, output, "--resume")
    assert resumed.returncode != 0 and "no successful check" in resumed.stderr
    assert (work / "built").read_text().splitlines() == ["one", "two"]
    assert (work / "build/two").read_bytes() == failed_image


def test_ctest_refuses_incomplete_registration_before_building(batches):
    work, recipe, paths = batches
    recipe.write_text(recipe.read_text().replace('three = ["last"]\n', ""))
    result = invoke(recipe, paths, work / "incomplete")
    assert result.returncode != 0 and "registered tests differ" in result.stderr
    assert not (work / "built").exists()


def test_ctest_reserves_storage_before_linking(batches):
    work, recipe, paths = batches
    budget = (16 if os.environ.get("GITHUB_ACTIONS") == "true" else 80) * 1024 ** 3
    recipe.write_text(recipe.read_text().replace("1048576", str(budget)))
    # Also before the objects, which are built together.
    recipe.write_text(recipe.read_text().replace("reserve_bytes", f'objects = [{json.dumps(sys.executable)}, "-c", "print(1, end=\'.o\')"]\nreserve_bytes'))
    result = invoke(recipe, paths, work / "no-room")
    assert result.returncode != 0 and "build budget exceeded" in result.stderr
    assert (work / "no-room/listed.json").exists() and not (work / "no-room/objects.json").exists()
    assert not (work / "built").exists()


def test_ctest_can_discard_the_images_that_pass(batches):
    work, recipe, paths = batches
    output = work / "output"
    result = invoke(recipe, paths, output, "--discard-images")
    assert result.returncode == 0, result.stderr
    assert (work / "ran").read_text().splitlines() == ["one", "one", "two", "three"]
    assert json.loads((output / "complete.json").read_text()) == {"targets": 3, "tests": 4}
    assert not any((work / "build" / name).exists() for name in ("one", "two", "three")) and not list(output.rglob("*.tar.zst*"))
    # The image of a failure stays, and only an archive could bring the others back.
    (work / "fail").touch()
    result = invoke(recipe, paths, work / "failed", "--discard-images")
    assert result.returncode != 0 and "two: tests failed" in result.stderr and (work / "build/two").exists()
    result = invoke(recipe, paths, work / "failed", "--discard-images", "--resume")
    assert result.returncode != 0 and "cannot be resumed" in result.stderr
