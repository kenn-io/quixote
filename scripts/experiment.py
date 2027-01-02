#!/usr/bin/env -S uv run --no-sync python
"""Build, measure, replay and preserve an experiment from explicit TOML recipes."""
import argparse
from compression import zstd
import fcntl
import fnmatch
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import resource
import shutil
import signal
from statistics import median
from string import Template
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib

from workspace import MAX_BUILD_BYTES, MIN_FREE_BYTES, check
import cancellation


def digest(path):
    with Path(path).open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def write_json(path, value):
    with Path(path).open("x") as output:
        json.dump(value, output, indent=2, allow_nan=False)
        output.write("\n")


def load_plan(recipe, paths, output):
    with paths.open("rb") as source:
        host = tomllib.load(source)
    variables = host["paths"] | {"output": str(output.resolve())}
    for name in ("repo", "build_directory", "work"):
        if not Path(variables[name]).is_absolute():
            raise ValueError(f"paths.{name} must be absolute")

    def expand(value):
        if isinstance(value, str):
            return Template(value).substitute(variables)
        if isinstance(value, list):
            return [expand(item) for item in value]
        if isinstance(value, dict):
            return {expand(key): expand(item) for key, item in value.items()}
        return value

    with recipe.open("rb") as source:
        plan = expand(tomllib.load(source))
    measure = plan.get("measure", {})
    if case_source := measure.get("cases_from"):
        case_path = (recipe.parent / case_source).resolve()
        with case_path.open("rb") as source:
            shared = tomllib.load(source)["measure"]["cases"]
        measure["cases"] = expand(shared) + measure.get("cases", [])
        measure["cases_source_sha256"] = digest(case_path)
        plan.setdefault("inputs", {}).setdefault(str(case_path), digest(case_path))
    plan["paths"] = variables
    plan["environment"] = expand(host.get("environment", {})) | plan.get("environment", {})
    plan["prefix"] = host.get("prefix", [])
    plan["recipe_sha256"] = digest(recipe)
    plan["paths_sha256"] = digest(paths)
    plan["runner_sha256"] = digest(__file__)
    return plan


def valid_name(name):
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", name):
        raise ValueError(f"invalid experiment name: {name!r}")
    return name


def execute(command, cwd, environment, timeout):
    """Always return a receipt, including partial output when a process fails."""
    started = time.time()
    record = dict(command=command, cwd=str(cwd), environment=environment,
                  started=started, load_before=os.getloadavg())
    try:
        with subprocess.Popen(command, cwd=cwd, env=os.environ | environment,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, errors="backslashreplace", start_new_session=True) as process:
            record["pid"] = process.pid
            try:
                stdout, stderr = process.communicate(timeout=timeout)
                record.update(returncode=process.returncode, stdout=stdout, stderr=stderr)
            except (subprocess.TimeoutExpired, KeyboardInterrupt) as error:
                # Let Ninja stop its separate compiler job groups before killing it.
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
                # A wrapper can exit while a silent child still holds resources.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                stdout, stderr = process.communicate()
                record.update(error="interrupted" if isinstance(error, KeyboardInterrupt) else "timeout",
                              returncode=process.returncode, stdout=stdout, stderr=stderr)
    except OSError as error:
        record.update(error=str(error), returncode=None, stdout="", stderr="")
    record.update(finished=time.time(), load_after=os.getloadavg())
    return record


def replace_arguments(command, replacements):
    for old in replacements:
        if old not in command:
            raise ValueError(f"replacement is not an argv element: {old}")
    return [replacements.get(arg, arg) for arg in command]


def measurement_command(plan, case, variant):
    arguments = replace_arguments([*plan["prefix"], *variant.get("argv", case["argv"])],
                                  variant.get("replace", {}))
    prefix_size = len(plan["prefix"])
    return [*arguments[:prefix_size], str(Path(plan["measure"]["launch"])),
            *arguments[prefix_size:], *variant.get("append", [])]


def run_steps(plan, phase, output):
    steps = plan.get(phase, [])
    if not steps:
        raise ValueError(f"recipe has no {phase} steps")
    for path, expected in plan.get("inputs", {}).items():
        if digest(path) != expected:
            raise ValueError(f"input hash differs: {path}")
    output.mkdir(parents=True, exist_ok=False)
    write_json(output / "recipe.json", plan)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    for step in steps:
        name = valid_name(step["name"])
        if ("argv" in step) == ("recipe" in step):
            raise ValueError(f"{name}: provide either argv or a recorded recipe")
        if "recipe" in step:
            command = json.loads(Path(step["recipe"]).read_text())["command"]
        else:
            command = step["argv"]
        replacements = step.get("replace", {})
        command = replace_arguments(command, replacements) + step.get("append", [])
        if phase == "build" or "reserve_bytes" in step:
            reserve = step.get("reserve_bytes", 0)
            if type(reserve) is not int or not 0 <= reserve <= MAX_BUILD_BYTES:
                raise ValueError("reserve_bytes must fit within the build budget")
            check(Path(plan["paths"]["repo"]),
                  max_build_bytes=MAX_BUILD_BYTES - reserve,
                  min_free_bytes=MIN_FREE_BYTES + reserve,
                  build_directory=Path(plan["paths"]["build_directory"]))
        record = execute(command, step["cwd"],
                         plan["environment"] | step.get("environment", {}),
                         step.get("timeout", 180))
        write_json(output / f"{name}.json", record)
        if record.get("error"):
            raise RuntimeError(f"{name}: {record['error']}; see {output}")
        expected = record["returncode"] != 0 if step.get("expect_nonzero") else record["returncode"] == 0
        if (not expected or step.get("stderr_contains", "") not in record["stderr"] or
                step.get("stdout_contains", "") not in record["stdout"]):
            raise RuntimeError(f"{name}: unexpected result; see {output / (name + '.json')}")
        print(f"{name}: expected result", flush=True)


def assign_tests(targets, registered):
    """The registered tests of each target. A name such as sql/* stands for all tests that begin like it."""
    found = {(target, name): sorted(fnmatch.filter(registered, name)) for target, names in targets.items() for name in names}
    if not all(found.values()) or sorted(test for tests in found.values() for test in tests) != sorted(registered):
        raise ValueError("registered tests differ from ctest.targets")
    return {target: [test for name in names for test in found[target, name]] for target, names in targets.items()}


def part_of(targets, part):
    """The targets of one part, such as 2/3. Every third one belongs to it, so each part has some of each area."""
    match = re.fullmatch(r"([1-9]\d*)/([1-9]\d*)", part)
    if not match or int(match[1]) > int(match[2]):
        raise ValueError(f"--part is a number and a count such as 2/3, not {part}")
    names = list(targets)[int(match[1]) - 1::int(match[2])]
    if not names:
        raise ValueError(f"part {part} has no targets")
    return {name: targets[name] for name in names}


def seconds(record):
    return round(record["finished"] - record["started"])


def run_ctest(plan, output, lock_path, resume=False, discard=False):
    """Qualify one executable at a time; retire passing images after completion. With `discard` they are not archived at all, which takes
    seconds for each, but then nobody can resume the suite."""
    if discard and resume:
        raise ValueError("a suite that discards its images cannot be resumed")
    for path, expected in plan.get("inputs", {}).items():
        if digest(path) != expected:
            raise ValueError(f"input hash differs: {path}")
    config = plan["ctest"]
    selection = config.get("include_regex")
    if selection is not None and (not isinstance(selection, str) or not selection):
        raise ValueError("ctest.include_regex requires a nonempty regex")
    directory = Path(config["directory"]).resolve()
    targets = config["targets"]
    retained = set(config.get("retain_images", []))
    if retained - targets.keys():
        raise ValueError("ctest.retain_images must name ctest.targets")
    reserve = config["reserve_bytes"]
    if type(reserve) is not int or not 0 < reserve <= MAX_BUILD_BYTES:
        raise ValueError("ctest.reserve_bytes must be positive and within the build budget")
    names = [name for tests in targets.values() for name in tests]
    if not names or len(names) != len(set(names)) or any(not tests for tests in targets.values()):
        raise ValueError("ctest.targets must assign each test exactly once")
    for target in targets:
        valid_name(target)
    environment = plan["environment"] | config.get("environment", {})
    if resume:
        previous_plan = json.loads((output / "recipe.json").read_text())
        current_plan = plan.copy()
        previous_plan.pop("runner_sha256")
        current_plan.pop("runner_sha256")
        if previous_plan != current_plan:
            raise ValueError("resume recipe differs from the interrupted suite")
        if (output / "complete.json").exists():
            raise ValueError("suite is already complete")
        attempt = len(list(output.glob("resume-plan-*.json")))
        write_json(output / f"resume-plan-{attempt}.json", plan)
    else:
        output.mkdir(parents=True, exist_ok=False)
        write_json(output / "recipe.json", plan)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))

    def registration(receipt):
        command = [plan["paths"]["ctest"], "--test-dir", str(directory), "--show-only=json-v1"]
        if selection is not None:
            command += ["-R", selection]
        record = execute(command, directory, environment, 180)
        write_json(receipt, record)
        if record.get("error") or record["returncode"] != 0:
            raise RuntimeError(f"CTest registration failed; see {receipt}")
        tests = {test["name"]: test for test in json.loads(record["stdout"])["tests"]}
        assign_tests(targets, tests)
        return tests

    receipt = output / "registration.json"
    if resume:
        receipt = output / f"registration-resume-{attempt}.json"
    # All targets have to be right, also those of the other parts.
    chosen = assign_tests(targets, registration(receipt))
    if "part" in plan:
        chosen = part_of(chosen, plan["part"])

    def headroom():
        return check(Path(plan["paths"]["repo"]),
                     max_build_bytes=MAX_BUILD_BYTES - reserve,
                     min_free_bytes=MIN_FREE_BYTES + reserve,
                     build_directory=Path(plan["paths"]["build_directory"]))

    if "objects" in config and not resume:
        # A program is one source file or a few, so to build one after the other keeps one processor busy. Objects are
        # small, and all of them have room. The programs are not, so these are still linked one at a time.
        listed = execute([*config["objects"], *chosen], directory, plan["environment"], 180)
        write_json(output / "listed.json", listed)
        objects = [name for name in listed["stdout"].splitlines() if name.endswith(".o")]
        if listed.get("error") or listed["returncode"] != 0 or not objects:
            raise RuntimeError(f"the objects of the targets are not known; see {output / 'listed.json'}")
        headroom()
        record = execute([*config["build"], *objects], directory, plan["environment"], config.get("build_timeout", 1200))
        write_json(output / "objects.json", record)
        if record.get("error") or record["returncode"] != 0:
            raise RuntimeError(f"an object does not build; see {output / 'objects.json'}")
        print(f"{len(objects)} objects for {len(chosen)} targets built in {seconds(record)} s", flush=True)
    for target, tests in chosen.items():
        for path, expected in plan.get("inputs", {}).items():
            if digest(path) != expected:
                raise ValueError(f"input hash differs: {path}")
        group = output / target
        test_command = [plan["paths"]["ctest"], "--test-dir", str(directory),
                        "--no-tests=error", "--output-on-failure", "-R",
                        "^(" + "|".join(re.escape(name) for name in tests) + ")$"]
        if resume and group.exists() and any(group.iterdir()):
            for phase, argv, env in (("build", [*config["build"], target], plan["environment"]),
                                     ("check", test_command, environment)):
                record = json.loads((group / f"{phase}.json").read_text())
                if (record.get("error") or record.get("returncode") != 0 or
                        record["command"] != argv or record["environment"] != env):
                    raise ValueError(f"{target}: completed target has no successful {phase}")
            previous = json.loads(json.loads((group / "registration.json").read_text())["stdout"])
            previous = {test["name"]: test for test in previous["tests"]}
            images = {str(Path(previous[name]["command"][0]).relative_to(directory)) for name in tests}
            archive = (group / "image.tar.zst").resolve()
            manifest = verify_archive(archive)
            pruned = json.loads((group / "prune.json").read_text())
            if (set(manifest["members"]) != images or pruned != dict(
                    files=len(images), bytes=sum(m["size"] for m in manifest["members"].values()))):
                raise ValueError(f"{target}: completed image evidence differs")
            size = pruned["bytes"]
            check(Path(plan["paths"]["repo"]), max_build_bytes=MAX_BUILD_BYTES - size,
                  min_free_bytes=MIN_FREE_BYTES + size,
                  build_directory=Path(plan["paths"]["build_directory"]))
            # CTest omits commands for missing executables. Recover one before comparing.
            restore(directory, sorted(images), archive, lock_path, False)
            try:
                current = registration(output / f"{receipt.stem}-{target}.json")
                if any(previous[name] != current[name] for name in tests):
                    raise ValueError(f"{target}: registered test differs")
            finally:
                prune(directory, sorted(images), archive, lock_path)
            print(f"{target}: verified completed tests", flush=True)
            continue
        group.mkdir(exist_ok=resume)
        used, free = headroom()
        write_json(group / "storage-before.json", dict(used=used, free=free, reserve=reserve))
        record = execute([*config["build"], target], directory, plan["environment"],
                         config.get("build_timeout", 1200))
        write_json(group / "build.json", record)
        if record.get("error") or record["returncode"] != 0:
            raise RuntimeError(f"{target}: build failed; see {group / 'build.json'}")
        used, free = check(Path(plan["paths"]["repo"]),
                           build_directory=Path(plan["paths"]["build_directory"]))
        write_json(group / "storage-linked.json", dict(used=used, free=free))
        registered = registration(group / "registration.json")
        images = set()
        for name in tests:
            command = registered[name].get("command", [])
            if not command:
                raise ValueError(f"{name}: registered executable is missing")
            image = Path(command[0])
            if image.is_symlink() or not image.is_file() or not image.resolve().is_relative_to(directory):
                raise ValueError(f"{name}: executable must be a regular file inside {directory}")
            images.add(str(image.relative_to(directory)))
        built = seconds(record)
        record = execute(test_command, directory, environment, config.get("timeout", 300))
        write_json(group / "check.json", record)
        if record.get("error") or record["returncode"] != 0:
            raise RuntimeError(f"{target}: tests failed; see {group / 'check.json'}")
        if discard:
            for image in images:
                (directory / image).unlink()
        else:
            archive = (group / "image.tar.zst").resolve()
            freeze(directory, sorted(images), archive)
            write_json(group / "prune.json", prune(directory, sorted(images), archive, lock_path))
        print(f"{target}: {len(tests)} tests passed in {seconds(record)} s, built in {built} s", flush=True)
    retired = {}
    for target in [] if discard else sorted(chosen.keys() - retained):
        archive = output / target / "image.tar.zst"
        manifest = json.loads(Path(str(archive) + ".manifest.json").read_text())
        if digest(archive) != manifest["archive_sha256"]:
            raise ValueError(f"{target}: archive hash differs")
        retired[target] = dict(archive_sha256=manifest["archive_sha256"], bytes=archive.stat().st_size)
    # Preserve all images until the entire suite succeeds, including resumed targets.
    for target in retired:
        (output / target / "image.tar.zst").unlink()
    if not discard:
        write_json(output / "retired-images.json", retired)
    write_json(output / "complete.json", dict(targets=len(chosen), tests=sum(map(len, chosen.values()))))


def validate_result(record, case, variant):
    if record.get("error") or record["returncode"] != 0 or record["stderr"]:
        raise ValueError(f"process failed: {record.get('error') or record['stderr'] or record['returncode']}")
    result = json.loads(record["stdout"])
    if 'cancel_samples' in result:
        cancellation.validate(result)
    for contract in (case["expect"], variant.get("expect", {})):
        for key, expected in contract.items():
            if result.get(key) != expected:
                raise ValueError(f"{key}: expected {expected!r}, got {result.get(key)!r}")
    held = case.get("expect_held_bytes", {}).get(record["variant"])
    if held is not None and result.get("held_bytes") != held:
        raise ValueError(f"held_bytes: expected {held!r}, got {result.get('held_bytes')!r}")
    accounting = variant.get("memory_accounting", "reported")
    if accounting not in ("reported", "unavailable"):
        raise ValueError(f"unknown memory_accounting: {accounting!r}")
    if accounting == "unavailable" and "held_bytes" in result and result["held_bytes"] != 0:
        raise ValueError("unavailable held-memory accounting requires a zero placeholder")
    fields = variant.get("cpu_fields", ["cpu_s"])
    if (not isinstance(fields, list) or not fields or
            any(not isinstance(key, str) for key in fields) or len(set(fields)) != len(fields)):
        raise ValueError("cpu_fields requires a nonempty list of distinct fields")
    cpu = 0.0
    for key in fields:
        value = result.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ValueError(f"invalid CPU counter {key}: {value!r}")
        cpu += value
    wall_field = variant.get("wall_field", "long_elapsed_s")
    if not isinstance(wall_field, str) or not wall_field:
        raise ValueError("wall_field requires a nonempty field name")
    result = result | {"cpu_s": cpu, "long_elapsed_s": result.get(wall_field)}
    for key in ("long_elapsed_s", "cpu_s"):
        if not isinstance(result.get(key), (float, int)) or not math.isfinite(result[key]) or result[key] <= 0:
            raise ValueError(f"{key}: expected a finite positive measurement")
    if "shorts" in case:
        spec = case["shorts"]
        samples = result["short_samples"]
        if len(samples) != spec["count"]:
            raise ValueError("incorrect number of short samples")
        schedule = [spec["start_us"] + i * spec["period_us"] for i in range(spec["count"])]
        if [sample["scheduled_us"] for sample in samples] != schedule:
            raise ValueError("short arrival schedule differs")
        for sample in samples:
            times = [sample["completed_s"], sample["submitted_s"]]
            if not all(math.isfinite(value) for value in times) or not times[0] >= times[1] >= sample["scheduled_us"] / 1e6:
                raise ValueError("invalid short arrival/completion timestamps")
            if spec.get("all_overlap") and not sample["during_long"]:
                raise ValueError("short query did not overlap long work")
    if type(variant.get("caller_waits", False)) is not bool:
        raise ValueError("caller_waits must be boolean")
    if variant.get("caller_waits"):
        if "shorts" not in case or type(result.get("caller_waits")) is not int or result["caller_waits"] != 1:
            raise ValueError("caller wait samples were not enabled")
        if type(result.get("pid")) is not int or result["pid"] != record["pid"]:
            raise ValueError("caller wait process identity differs")
        for sample in result["short_samples"]:
            begin, end = sample.get("observe_begin_s"), sample.get("observe_end_s")
            if (type(begin) not in (int, float) or type(end) not in (int, float) or
                    not math.isfinite(begin) or not math.isfinite(end) or
                    not 0 <= begin <= sample["submitted_s"] <= sample["completed_s"] <= end):
                raise ValueError("invalid caller wait observation window")
            for key in ("caller_tid", "cpu_begin_ns", "cpu_end_ns", "runqueue_begin_ns",
                        "runqueue_end_ns", "slices_begin", "slices_end"):
                if type(sample.get(key)) is not int or sample[key] < 0:
                    raise ValueError(f"invalid caller wait counter: {key}")
            if sample["caller_tid"] == 0 or any(
                    sample[end] < sample[begin] for begin, end in (
                        ("cpu_begin_ns", "cpu_end_ns"), ("runqueue_begin_ns", "runqueue_end_ns"),
                        ("slices_begin", "slices_end"))):
                raise ValueError("caller wait counters moved backward or lack a thread identity")
    return result


def short_latency_summary(samples, block):
    joint = [dict(index=index,
        actual_s=sample["completed_s"] - sample["submitted_s"],
        launch_lag_s=sample["submitted_s"] - sample["scheduled_us"] / 1e6,
        scheduled_s=sample["completed_s"] - sample["scheduled_us"] / 1e6)
        for index, sample in enumerate(samples)]
    position = math.ceil(.99 * len(joint)) - 1
    return dict(block=block,
        launch_lag_median_s=median(row["launch_lag_s"] for row in joint),
        launch_lag_p99_s=sorted(row["launch_lag_s"] for row in joint)[position],
        actual_p99_query=sorted(joint, key=lambda row: row["actual_s"])[position],
        scheduled_p99_query=sorted(joint, key=lambda row: row["scheduled_s"])[position])


def caller_wait_summary(samples, block):
    joint = []
    for index, sample in enumerate(samples):
        actual = sample["completed_s"] - sample["submitted_s"]
        outer = sample["observe_end_s"] - sample["observe_begin_s"]
        cpu = (sample["cpu_end_ns"] - sample["cpu_begin_ns"]) / 1e9
        queue = (sample["runqueue_end_ns"] - sample["runqueue_begin_ns"]) / 1e9
        joint.append(dict(index=index, caller_tid=sample["caller_tid"], actual_s=actual,
            scheduled_s=sample["completed_s"] - sample["scheduled_us"] / 1e6,
            outer_s=outer, cpu_s=cpu, runqueue_s=queue, observer_padding_s=outer - actual,
            unassigned_s=outer - cpu - queue, timeslices=sample["slices_end"] - sample["slices_begin"]))
    position = math.ceil(.99 * len(joint)) - 1
    percentiles = {"p99_" + key: sorted(row[key] for row in joint)[position]
                   for key in ("cpu_s", "runqueue_s", "observer_padding_s", "unassigned_s")}
    return dict(block=block, **percentiles,
                slowest=sorted(joint, key=lambda row: row["actual_s"], reverse=True)[:3])


def measurement_order(config):
    if config["blocks"] <= 0:
        raise ValueError("blocks must be positive")
    cases = [valid_name(case["name"]) for case in config["cases"]]
    variants = [valid_name(name) for name in config["variants"]]
    if not cases or len(set(cases)) != len(cases) or len(variants) < 2:
        raise ValueError("provide distinct cases and at least two variants")
    for case in config["cases"]:
        unknown = set(case.get("expect_held_bytes", {})) - set(variants)
        if unknown:
            raise ValueError(f"unknown held-memory variants: {sorted(unknown)}")
    rng = random.Random(config["seed"])
    order = []
    for block in range(config["blocks"]):
        shuffled = cases.copy()
        rng.shuffle(shuffled)
        for case in shuffled:
            modes = variants.copy()
            rng.shuffle(modes)
            order.extend(dict(block=block, case=case, variant=variant) for variant in modes)
    return order


def run_measurements(plan, output, *, prepare_only=False, prepared=False):
    config = plan["measure"]
    order = measurement_order(config)
    launch = Path(config["launch"])
    if launch.exists() or launch.is_symlink():
        raise ValueError(f"launch path already exists: {launch}")
    forbidden = ("QUIXOTE_RESEARCH", "QUIXOTE_PHASE", "CPUPROFILE", "HEAPPROFILE",
                 "LD_PRELOAD", "DYLD_INSERT_LIBRARIES")
    if any(key.startswith(forbidden) for key in os.environ | plan["environment"]):
        raise ValueError("remove inherited profiling/research/preload variables before timing")
    variant_keys = {key for variant in config["variants"].values()
                    for key in variant.get("environment", {})}
    if variant_keys & (os.environ.keys() | plan["environment"].keys()):
        raise ValueError("remove inherited variant environment variables before timing")
    check(Path(plan["paths"]["repo"]),
          build_directory=Path(plan["paths"]["build_directory"]))
    images = {variant["image"] for variant in config["variants"].values()}
    inputs = set(plan.get("inputs", {})) | images
    identities = {path: digest(path) for path in inputs}
    for path, expected in plan.get("inputs", {}).items():
        if identities[path] != expected:
            raise ValueError(f"input hash differs: {path}")
    frozen = dict(order=order, images=identities, recipe=plan, runner_sha256=digest(__file__))
    capsule = output / "images.tar.zst"
    if prepared:
        if json.loads((output / "plan.json").read_text()) != frozen:
            raise ValueError("prepared measurement differs from current inputs or recipe")
        if (output / "complete.json").exists() or any(
                (output / f"{item['block']}-{item['case']}-{item['variant']}.json").exists()
                for item in order):
            raise ValueError("prepared measurement already started")
        manifest = verify_archive(capsule)
        expected = {f"images/{identities[source]}": dict(
            sha256=identities[source], size=Path(source).stat().st_size) for source in images}
        if manifest["members"] != expected:
            raise ValueError("prepared measurement images differ")
    else:
        output.mkdir(parents=True, exist_ok=False)
        write_json(output / "plan.json", frozen)
        # Hashes cannot recover an executable after its build tree is reused.
        captured = output / "images"
        captured.mkdir()
        for source in sorted(images):
            destination = captured / identities[source]
            if not destination.exists():
                shutil.copyfile(source, destination)
                shutil.copymode(source, destination)
            if digest(destination) != identities[source]:
                raise ValueError(f"image changed while preserving it: {source}")
        freeze(output.resolve(), ["images"], capsule.resolve())
        prune(output.resolve(), ["images"], capsule.resolve(),
              Path(plan["paths"]["build_directory"]) / ".experiment.lock")
    if prepare_only:
        return
    cases = {case["name"]: case for case in config["cases"]}
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    try:
        for index, item in enumerate(order):
            variant = config["variants"][item["variant"]]
            image = Path(variant["image"])
            # A byte copy prevents inode history or clone layout varying by variant.
            with image.open("rb") as source, launch.open("xb") as destination:
                shutil.copyfileobj(source, destination, length=1024 * 1024)
            launch.chmod(0o755)
            launch_hash = digest(launch)
            if launch_hash != identities[str(image)]:
                raise ValueError(f"image changed before launch: {image}")
            case = cases[item["case"]]
            command = measurement_command(plan, case, variant)
            environment = plan["environment"] | variant.get("environment", {})
            record = item | execute(command, plan["paths"]["work"], environment, config.get("timeout", 180))
            record.update(source=str(image), image_sha256=launch_hash,
                          source_sha256=identities[str(image)])
            try:
                validate_result(record, case, variant)
                if digest(launch) != launch_hash:
                    raise ValueError("launch image changed during execution")
                record["validation_error"] = None
            except (ValueError, KeyError, TypeError) as error:
                record["validation_error"] = str(error)
            name = f"{item['block']}-{item['case']}-{item['variant']}.json"
            write_json(output / name, record)
            launch.unlink()
            if record["validation_error"]:
                raise RuntimeError(f"{name}: {record['validation_error']}")
            print(f"{index + 1}/{len(order)} {name}: validated", flush=True)
        if any(digest(path) != expected for path, expected in identities.items()):
            raise ValueError("protected input changed during measurement")
        write_json(output / "complete.json", dict(processes=len(order), failures=[]))
    finally:
        launch.unlink(missing_ok=True)


def summarize(plan, runs, all_variants=False):
    config = plan["measure"]
    baseline = config["baseline"]
    candidates = ([name for name in config["variants"] if name != baseline]
                  if all_variants else [config["candidate"]])
    if baseline not in config["variants"] or any(
            name not in config["variants"] or name == baseline for name in candidates):
        raise ValueError("comparisons require a known control and distinct candidates")
    frozen = json.loads((runs / "plan.json").read_text())
    if config.get("cases_source_sha256") != frozen["recipe"]["measure"].get("cases_source_sha256"):
        raise ValueError("case source differs from recorded measurement")
    complete = json.loads((runs / "complete.json").read_text())
    expected = measurement_order(config)
    if frozen["order"] != expected or complete != dict(processes=len(expected), failures=[]):
        raise ValueError("incomplete matrix or recipe differs from recorded order")
    cases = {case["name"]: case for case in config["cases"]}
    records, caller_records, cancel_records, short_records = {}, {}, {}, {}
    for item in expected:
        name = f"{item['block']}-{item['case']}-{item['variant']}.json"
        record = json.loads((runs / name).read_text())
        if any(record[key] != value for key, value in item.items()):
            raise ValueError(f"{name}: identity differs")
        variant = config["variants"][item["variant"]]
        case = cases[item["case"]]
        expected_source = variant["image"]
        if record["source"] != expected_source or record["image_sha256"] != frozen["images"][expected_source] or record["validation_error"]:
            raise ValueError(f"{name}: image identity or validation failed")
        if record["command"] != measurement_command(plan, case, variant) or record["environment"] != plan["environment"] | variant.get("environment", {}):
            raise ValueError(f"{name}: recorded command or environment differs")
        result = validate_result(record, case, variant)
        if 'cancel_samples' in result:
            cancel_records[item['block'], item['case'], item['variant']] = cancellation.summarize(result['cancel_samples'])
        held = (None if variant.get("memory_accounting", "reported") == "unavailable"
                else result["held_bytes"])
        values = dict(wall=result["long_elapsed_s"], cpu=result["cpu_s"], held=held)
        if "shorts" in cases[item["case"]] and result["short_samples"]:
            latency = short_latency_summary(result["short_samples"], item["block"])
            short_records[item["block"], item["case"], item["variant"]] = latency
            values["p99"] = latency["actual_p99_query"]["actual_s"]
            values["scheduled_p99"] = latency["scheduled_p99_query"]["scheduled_s"]
        records[item["block"], item["case"], item["variant"]] = values
        if variant.get("caller_waits") and result["short_samples"]:
            caller_records[item["block"], item["case"], item["variant"]] = caller_wait_summary(
                result["short_samples"], item["block"])
    comparisons = []
    if cancel_records and len(cancel_records) != len(records):
        raise ValueError('keep cancellation and fixed-work measurements in separate matrices')
    for candidate_name in candidates:
        if cancel_records:
            break
        for case in cases:
            pairs = [(records[b, case, candidate_name], records[b, case, baseline])
                     for b in range(config["blocks"])]
            row = dict(case=case, candidate=candidate_name, control=baseline)
            candidate_reported = config["variants"][candidate_name].get("memory_accounting", "reported") == "reported"
            baseline_reported = config["variants"][baseline].get("memory_accounting", "reported") == "reported"
            if candidate_reported and baseline_reported:
                declared = cases[case].get("expect_held_bytes", {})
                capacities_declared = {candidate_name, baseline} <= declared.keys()
                for candidate, control in pairs:
                    if candidate["held"] != control["held"] and not capacities_declared:
                        raise ValueError(f"{case}: retained bytes differ")
            row["held_bytes"] = dict(comparable=candidate_reported and baseline_reported,
                candidate=[a["held"] for a, _ in pairs] if candidate_reported else None,
                control=[b["held"] for _, b in pairs] if baseline_reported else None)
            for metric in pairs[0][0]:
                if metric == "held":
                    continue
                values = [b[metric] / a[metric] if metric == "wall" else a[metric] / b[metric]
                          for a, b in pairs]
                row["speed" if metric == "wall" else metric] = dict(median=median(values), pairs=values)
            comparisons.append(row)
    roles = {"baseline", "candidate"}
    if ({key: value for key, value in config.items() if key not in roles} !=
            {key: value for key, value in frozen["recipe"]["measure"].items() if key not in roles}):
        raise ValueError("measurement contract differs from recorded measurement")
    measurements = []
    for case in cases:
        for variant_name, variant in config["variants"].items():
            row = dict(case=case, variant=variant_name,
                       image_sha256=frozen["images"][variant["image"]])
            samples = [records[b, case, variant_name] for b in range(config["blocks"])]
            for metric in ("wall", "cpu", "p99", "scheduled_p99"):
                if metric in samples[0]:
                    values = [sample[metric] for sample in samples]
                    row[metric + "_s"] = dict(samples=values, min=min(values),
                                             median=median(values), max=max(values))
            if variant.get("caller_waits") and (0, case, variant_name) in caller_records:
                row["caller_waits"] = [caller_records[b, case, variant_name]
                                       for b in range(config["blocks"])]
            if (0, case, variant_name) in short_records:
                row["short_latency"] = [short_records[b, case, variant_name]
                                        for b in range(config["blocks"])]
            if (0, case, variant_name) in cancel_records:
                row['cancellation'] = [cancel_records[b, case, variant_name]
                                       for b in range(config['blocks'])]
            measurements.append(row)
    result = dict(processes=len(records), comparisons=comparisons, measurements=measurements,
                  scope="Paired implementation screen; does not replace the project's acceptance gates.")
    if cancel_records:
        result.update(cancellation=True,
            scope='Cancellation latency and outcome counts; process wall/CPU include retries and validation.')
    return result


def format_report(summary):
    if summary.get('cancellation'):
        lines = ['Cancellation latency (microseconds). Process wall/CPU include retries and validation.', '',
            '| Case | Variant | Block | Cancelled | Completed | Request median (us) | Request p99 (us) | Observed p99 (us) |',
            '| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |']
        for row in summary['measurements']:
            for block, sample in enumerate(row['cancellation']):
                latencies = [sample['cancelled_us'][name].get(stat) for name, stat in (
                    ('request_us', 'median'), ('request_us', 'p99'), ('observed_us', 'p99'))]
                values = ['—' if value is None else f'{value:.3f}' for value in latencies]
                lines.append(f"| {row['case']} | {row['variant']} | {block} | {sample['cancelled']} | "
                             f"{sample['completed']} | " + ' | '.join(values) + ' |')
        return '\n'.join(lines) + '\n'
    lines = [f"Control: `{summary['comparisons'][0]['control']}`. "
             f"Validated records: {summary['processes']}.", "",
             "Values are medians across blocks. Speed above 1 and CPU/p99 below 1 favor the candidate.",
             "Faster pairs count strictly faster wall times. Held bytes show control → candidate; — means no short queries.",
             "", "| Case | Candidate | Speed | Faster pairs | CPU | Actual p99 | Scheduled p99 | Held bytes |",
             "| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |"]
    for row in summary["comparisons"]:
        speed, cpu, p99, scheduled = [
            f"{row[metric]['median']:.3f}" if metric in row else "—"
            for metric in ("speed", "cpu", "p99", "scheduled_p99")]
        pairs = row["speed"]["pairs"]
        wins = f"{sum(value > 1 for value in pairs)}/{len(pairs)}"
        held = row["held_bytes"]
        capacity = (f"{median(held['control']):g} → {median(held['candidate']):g}"
                    if held["comparable"] else "unavailable")
        lines.append("| " + " | ".join([
            row["case"], row["candidate"], speed, wins, cpu, p99, scheduled, capacity]) + " |")
    lines += ["", "| Case | Variant | Wall seconds (min / median / max) | CPU seconds (min / median / max) |",
              "| --- | --- | ---: | ---: |"]
    for row in summary["measurements"]:
        values = [" / ".join(f"{row[metric][key]:.3f}" for key in ("min", "median", "max"))
                  for metric in ("wall_s", "cpu_s")]
        lines.append("| " + " | ".join([row["case"], row["variant"], *values]) + " |")
    callers = [row for row in summary["measurements"] if "caller_waits" in row]
    if callers:
        lines += ["", "Caller components are marginal p99 values in microseconds; do not add them together.",
                  "Unassigned time is signed outer wall minus caller CPU and run-queue time; it is not uniquely blocked time.",
                  "", "| Case | Variant | Block | Caller CPU p99 | Run-queue p99 | Observer padding p99 | Unassigned p99 |",
                  "| --- | --- | ---: | ---: | ---: | ---: | ---: |"]
        for row in callers:
            for block in row["caller_waits"]:
                values = [f"{block['p99_' + key] * 1e6:.3f}" for key in
                          ("cpu_s", "runqueue_s", "observer_padding_s", "unassigned_s")]
                lines.append("| " + " | ".join([
                    row["case"], row["variant"], str(block["block"]), *values]) + " |")
    return "\n".join([*lines, "", summary["scope"], ""])


def selected_files(root, includes):
    paths = set()
    for name in includes:
        path = root / name
        if path.is_symlink() or not path.resolve().is_relative_to(root) or not path.exists():
            raise ValueError(f"include must exist inside the evidence root: {name}")
        paths.update(path.rglob("*") if path.is_dir() else [path])
    for path in paths:
        if path.is_symlink() or not path.resolve().is_relative_to(root):
            raise ValueError(f"evidence must be regular files inside its root: {path}")
    return sorted(path for path in paths if path.is_file())


def verify_archive(archive):
    manifest = json.loads(Path(str(archive) + ".manifest.json").read_text())
    if digest(archive) != manifest["archive_sha256"]:
        raise ValueError("archive hash differs")
    actual = {}
    with zstd.open(archive, "rb") as compressed:
        with tarfile.open(fileobj=compressed, mode="r|") as source:
            for member in source:
                if not member.isfile() or member.name in actual:
                    raise ValueError(f"invalid archive member: {member.name}")
                actual[member.name] = dict(
                    sha256=hashlib.file_digest(source.extractfile(member), "sha256").hexdigest(),
                    size=member.size)
    if actual != manifest["members"]:
        raise ValueError("archive contents differ from manifest")
    return manifest


def freeze(root, includes, archive, *, level=3):
    paths = selected_files(root, includes)
    if not paths or archive in paths:
        raise ValueError("select evidence files, excluding the archive itself")
    directories = [(root / name).resolve() for name in includes
                   if (root / name).is_dir()]
    for path in paths:
        if (path.name in {"CMakeCache.txt", "build.ninja", "pyvenv.cfg"} and
                any(path.is_relative_to(directory) for directory in directories)):
            raise ValueError(
                f"generated tree selected via {path.relative_to(root)}; "
                "select sources, build flags and required images explicitly")
    manifest_path = Path(str(archive) + ".manifest.json")
    if archive.exists() or manifest_path.exists():
        raise ValueError("archive or manifest already exists")
    members = {str(path.relative_to(root)): dict(sha256=digest(path), size=path.stat().st_size)
               for path in paths}
    with zstd.open(archive, "xb", level=level) as compressed:
        with tarfile.open(fileobj=compressed, mode="w|", dereference=True) as output:
            for path in paths:
                output.add(path, arcname=str(path.relative_to(root)), recursive=False)
    write_json(manifest_path, dict(archive_sha256=digest(archive), members=members))
    verify_archive(archive)
    return dict(archive=str(archive), members=len(members))


def prune(root, includes, archive, lock_path):
    paths = selected_files(root, includes)
    active_lock = lock_path.resolve()
    if any(path.resolve() == active_lock for path in paths):
        raise ValueError("cannot prune the active workspace lock")
    manifest = verify_archive(archive)
    # Check the entire selection before removing anything.
    for path in paths:
        member = manifest["members"].get(str(path.relative_to(root)))
        if member != dict(sha256=digest(path), size=path.stat().st_size):
            raise ValueError(f"file is not recoverable from this archive: {path}")
    removed = sum(path.stat().st_size for path in paths)
    for path in paths:
        path.unlink()
    return dict(files=len(paths), bytes=removed)


def restore(root, includes, archive, lock_path, replace):
    manifest = verify_archive(archive)
    selected = set()
    for include in includes:
        prefix = Path(include)
        if prefix.is_absolute() or ".." in prefix.parts:
            raise ValueError(f"include must be inside the evidence root: {include}")
        names = {name for name in manifest["members"] if prefix == Path(".") or
                 name == str(prefix) or name.startswith(str(prefix) + "/")}
        if not names:
            raise ValueError(f"include is absent from the archive: {include}")
        selected.update(names)
    # Validate the whole selection before writing the first file.
    for name in selected:
        target = root / name
        if target.resolve() == lock_path.resolve():
            raise ValueError("cannot restore the active workspace lock")
        if target.is_symlink() or not target.resolve().is_relative_to(root):
            raise ValueError(f"destination must be inside the evidence root: {name}")
        if target.exists() and (not target.is_file() or
                (not replace and digest(target) != manifest["members"][name]["sha256"])):
            raise ValueError(f"destination has different bytes; use --replace: {name}")
    with zstd.open(archive, "rb") as compressed:
        with tarfile.open(fileobj=compressed, mode="r|") as source:
            for member in source:
                if member.name not in selected:
                    continue
                target = root / member.name
                target.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.TemporaryDirectory(dir=target.parent, prefix=".restore-") as stage:
                    temporary = Path(stage) / target.name
                    with temporary.open("xb") as output:
                        shutil.copyfileobj(source.extractfile(member), output)
                    expected = manifest["members"][member.name]
                    if dict(sha256=digest(temporary), size=temporary.stat().st_size) != expected:
                        raise ValueError(f"restored bytes differ from manifest: {member.name}")
                    temporary.chmod(member.mode & 0o777)
                    os.replace(temporary, target)
    return dict(files=len(selected), bytes=sum(manifest["members"][name]["size"] for name in selected))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("build", "check", "qualify", "ctest", "run", "summarize", "report"):
        command = actions.add_parser(action)
        command.add_argument("recipe", type=Path)
        command.add_argument("--paths", type=Path, required=True)
        if action == "ctest":
            command.add_argument("--part", help="Run only this part of the targets, such as 2/3")
            command.add_argument("--discard-images", action="store_true",
                                 help="Delete the program of each target that passes, without an archive")
            command.add_argument("--resume", action="store_true",
                                 help="Resume after storage recovery; verify completed evidence")
        if action == "run":
            preparation = command.add_mutually_exclusive_group()
            preparation.add_argument("--prepare-only", action="store_true",
                                     help="Preserve inputs without launching measurements")
            preparation.add_argument("--prepared", action="store_true",
                                     help="Run an unchanged prepared matrix without archiving")
        if action in ("run", "summarize", "report"):
            command.add_argument("--seed", type=int)
            command.add_argument("--blocks", type=int)
        if action in ("summarize", "report"):
            command.add_argument("--runs", type=Path, required=True)
            command.add_argument("--baseline")
        if action == "summarize":
            command.add_argument("--candidate")
        else:
            command.add_argument("--output", type=Path, required=True)
    for action in ("freeze", "verify", "prune", "restore"):
        command = actions.add_parser(action)
        command.add_argument("--paths", type=Path, required=True)
        command.add_argument("--archive", type=Path, required=True)
        if action == "freeze":
            command.add_argument("--level", type=int, default=3,
                                 help="Zstandard compression level for this capsule")
        if action != "verify":
            command.add_argument("--root", type=Path, required=True)
            command.add_argument("--include", action="append", required=True)
        if action == "restore":
            command.add_argument("--replace", action="store_true")
    args = parser.parse_args()
    try:
        with args.paths.open("rb") as source:
            host = tomllib.load(source)
            directory = Path(host["paths"]["build_directory"])
        if not directory.is_absolute():
            raise ValueError("paths.build_directory must be absolute")
        directory.mkdir(parents=True, exist_ok=True)
        lock_path = directory / ".experiment.lock"
        with lock_path.open("a") as lock:
            mode = fcntl.LOCK_EX if args.action == "run" else fcntl.LOCK_SH
            try:
                fcntl.flock(lock, mode | fcntl.LOCK_NB)
            except BlockingIOError:
                print(f"Waiting for workspace: {directory}", file=sys.stderr, flush=True)
                fcntl.flock(lock, mode)
            if args.action == "freeze":
                result = freeze(args.root.resolve(), args.include, args.archive.resolve(),
                                level=args.level)
            elif args.action == "prune":
                result = prune(args.root.resolve(), args.include, args.archive.resolve(), lock_path)
            elif args.action == "restore":
                check(Path(host["paths"]["repo"]), build_directory=directory)
                result = restore(args.root.resolve(), args.include, args.archive.resolve(),
                                 lock_path, args.replace)
            elif args.action == "verify":
                result = dict(members=len(verify_archive(args.archive)["members"]))
            elif args.action == "qualify":
                plans = [(phase, load_plan(args.recipe, args.paths, args.output / phase))
                         for phase in ("build", "check")]
                for phase, plan in plans:
                    if not plan.get(phase):
                        raise ValueError(f"recipe has no {phase} steps")
                args.output.mkdir(parents=True, exist_ok=False)
                for phase, plan in plans:
                    run_steps(plan, phase, args.output / phase)
                result = None
            else:
                plan = load_plan(args.recipe, args.paths,
                                 args.runs if args.action in ("summarize", "report") else args.output)
                if args.action in ("run", "summarize", "report"):
                    for key in ("seed", "blocks"):
                        if getattr(args, key) is not None:
                            plan["measure"][key] = getattr(args, key)
                if args.action in ("summarize", "report"):
                    if args.baseline is not None:
                        plan["measure"]["baseline"] = args.baseline
                    if args.action == "summarize" and args.candidate is not None:
                        plan["measure"]["candidate"] = args.candidate
                    result = summarize(plan, args.runs, all_variants=args.action == "report")
                    if args.action == "report":
                        markdown = format_report(result)
                        args.output.mkdir(parents=True, exist_ok=False)
                        write_json(args.output / "summary.json", result)
                        with (args.output / "report.md").open("x") as output:
                            output.write(markdown)
                        print(markdown, end="")
                        result = None
                elif args.action == "run":
                    run_measurements(plan, args.output, prepare_only=args.prepare_only,
                                     prepared=args.prepared)
                    result = None
                elif args.action == "ctest":
                    if args.part:
                        plan["part"] = args.part
                    run_ctest(plan, args.output, lock_path, args.resume, args.discard_images)
                    result = None
                else:
                    run_steps(plan, args.action, args.output)
                    result = None
        if result is not None:
            print(json.dumps(result, indent=2, allow_nan=False))
    except (OSError, ValueError, KeyError, RuntimeError, tarfile.TarError) as error:
        parser.exit(1, f"{args.action}: {error}\n")


if __name__ == "__main__":
    main()
