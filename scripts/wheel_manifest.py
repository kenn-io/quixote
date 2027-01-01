"""Validate the repaired candidates of all platforms and their source/execution identities."""
import argparse
from email.parser import BytesParser
import hashlib
import json
from pathlib import Path
import shutil
import struct
import sys
import tarfile
import tomllib
import xml.etree.ElementTree as ET
import zipfile

EXPECTED_ABIS = tuple(f"cp3{minor}" for minor in range(11, 16))
EXPECTED_PLATFORMS = ("manylinux_2_28_x86_64", "manylinux_2_28_aarch64", "macosx_15_0_arm64", "win_amd64")
EXPECTED_CELLS = tuple((abi, platform) for platform in EXPECTED_PLATFORMS for abi in EXPECTED_ABIS)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def wheel_platform_os(wheel_name):
    if "macosx" in wheel_name:
        return "darwin"
    if "win_" in wheel_name:
        return "windows"
    return "linux"


def native_module_suffix(wheel_name):
    return ".pyd" if wheel_platform_os(wheel_name) == "windows" else ".so"


def artifact_directory(root, wheel):
    abi = wheel.name.split("-")[-3]
    machine = "-aarch64" if "aarch64" in wheel.name else ""
    return root / f"{abi}-{wheel_platform_os(wheel.name)}{machine}"


def engine_digest(build):
    """The hash of all object files of the engine. They are the same for each Python: the binding to it is not among them."""
    objects = sorted(path for directory in (build / "CMakeFiles").glob("quixote_*.dir") for path in directory.rglob("*.o*")
                     if path.suffix in {".o", ".obj"})
    lines = [f"{path.relative_to(build).as_posix()} {digest(path)}\n" for path in objects]
    return hashlib.sha256("".join(lines).encode()).hexdigest() if lines else None


def capture_artifacts(root, wheel, build, *, outcome, module_path=None,
                      checks_path=None, error=None):
    directory = artifact_directory(root, wheel)
    if outcome == "built":
        directory = directory.with_name(directory.name + "-built")
    if outcome in {"running", "built"}:
        directory.mkdir(parents=True, mode=0o775)
        # Linux runs as root with the host's group; the host must be able to clean up.
        directory.chmod(0o775)
        shutil.copy2(wheel, directory / wheel.name)
    else:
        require((directory / wheel.name).is_file()
                and digest(directory / wheel.name) == digest(wheel), "captured wheel differs")
    reports = {}
    for source in [build / "CMakeCache.txt", build / "build.ninja",
                   build / "CMakeFiles/rules.ninja", checks_path or Path("checks.xml")]:
        if source.is_file():
            shutil.copy2(source, directory / source.name)
            reports[source.name] = digest(directory / source.name)
    module = None
    if module_path is not None:
        shutil.copy2(module_path, directory / module_path.name)
        module = dict(name=module_path.name, sha256=digest(module_path))
    if outcome == "passed":
        require(set(reports) == {"CMakeCache.txt", "build.ninja", "rules.ninja", "checks.xml"}
                and module is not None, "passed check is missing artifacts")
    result = dict(outcome=outcome, python=sys.version,
                  wheel=dict(name=wheel.name, sha256=digest(wheel)), engine=engine_digest(build),
                  module=module, reports=reports, error=error)
    temporary = directory / "artifact.json.tmp"
    temporary.write_text(json.dumps(result, indent=2) + "\n")
    temporary.replace(directory / "artifact.json")
    return directory


# Match pytest's skip markers, including optional Vortex tests (default wheels
# build without Vortex) and platform-specific tests.
VORTEX_SKIPS = {
    ("test_vortex", name, "requires the optional Vortex component")
    for name in (
        "test_round_trip_pyarrow_table",
        "test_columns_and_filter",
        "test_string_view_predicates",
        "test_aggregates_of_lengths_beside_the_text",
        "test_dense_filtered_batches_outlive_scan",
        "test_partial_pushdown_preserves_nulls_and_counts",
        "test_sql_read_vortex_and_copy",
        "test_decimal_reductions_across_files",
        "test_sql_join_filters_probe_and_keeps_duplicate_matches",
        "test_composite_join_checks_pairs_and_preserves_anti_rows",
        "test_deferred_composite_join_aligns_payload_across_files",
        "test_join_with_only_key_bounds_leaves_filtering_to_join",
        "test_overwrite_rule",
        "test_a_write_that_fails_halfway_names_the_file",
        "test_reading_names_the_file",
        "test_pathlike_and_list",
        "test_folder_and_pattern",
        "test_sql_tables_accept_vortex_directories",
        "test_late_topk_vortex",
    )
}

MACOS_SKIPS = {
    ("test_paths", "test_pathlike_surrogateescaped_filename", "Linux filesystem byte-name support"),
    ("test_parquet", "test_grouped_semi_join_reads_shared_columns_once[1]", "Linux read accounting"),
    ("test_parquet", "test_grouped_semi_join_reads_shared_columns_once[4]", "Linux read accounting"),
}

WINDOWS_SKIPS = MACOS_SKIPS | {
    ("test_parquet", "test_grouped_semi_join_reads_each_file_projection[True]",
     "os.replace cannot replace a file another handle has open on Windows"),
    ("test_parquet", "test_multi_file_descriptor_lifetime",
     "requires a file descriptor directory"),
    ("test_file_errors", "test_reading_names_a_link_that_leads_nowhere", "needs symbolic links"),
    ("test_file_errors", "test_a_file_deleted_after_planning_is_named", "Windows does not delete an open file"),
    ("test_file_errors", "test_a_write_that_fails_halfway_names_the_file", "Windows has no limit for the size of a file"),
    ("test_ergonomics", "test_fork_after_default_session_runs_cleanly_in_child",
     "requires POSIX fork"),
    ("test_cancellation", "test_sigint_while_python_producer_needs_gil", "sends SIGINT, which is POSIX-only"),
    ("test_command", "test_ctrl_c_and_a_closed_pipe_end_it_as_a_program_and_not_as_python", "Windows has no such signals"),
    ("test_command", "test_the_examples_of_the_guide", "the examples are lines for a shell"),
    ("test_optional_python", "test_this_python_has_every_name_that_the_module_uses",
     "Windows does not import a module with an unknown function"),
}

EXPECTED_SKIPS = {
    "linux": VORTEX_SKIPS,
    "darwin": VORTEX_SKIPS | MACOS_SKIPS,
    "windows": VORTEX_SKIPS | WINDOWS_SKIPS,
}


# All wheels of a platform hold the same engine, and write_manifest() checks that. So one of them runs all tests, and
# the others only those of the binding. The oldest Python runs all, because other workflows do that with a newer one.
FULL_SUITE_ABI = EXPECTED_ABIS[0]
# What can differ between versions of Python: exchange of data, errors, threads, signals, lifetimes and the exit. And
# every public name once, because each version compiles its own binding. test_wheel_manifest.py checks the names.
BINDING_TESTS = (
    "test_adbc",
    "test_adbc_append_schemas",
    "test_adbc_bound_slices",
    "test_adbc_many_rows",
    "test_arrow_needed_columns",
    "test_arrow_types",
    "test_binding_calls",
    "test_bit_aggregates",
    "test_cancellation",
    "test_capsules",
    "test_date_format",
    "test_ergonomics",
    "test_errors",
    "test_ewm_mean",
    "test_executor",
    "test_expression_ops",
    "test_file_errors",
    "test_fill_gaps",
    "test_inspection",
    "test_installed",
    "test_interchange_batch_perf",
    "test_kept_memory",
    "test_leak_warnings",
    "test_lifecycle",
    "test_map",
    "test_math_expr",
    "test_nested_parquet",
    "test_optional_python",
    "test_package",
    "test_pair_aggregates",
    "test_parquet_brotli",
    "test_parquet_compression_level",
    "test_parquet_write",
    "test_paths",
    "test_polars",
    "test_profiling",
    "test_quantiles",
    "test_query",
    "test_radix_swiss_regex_perf",
    "test_regex",
    "test_retention",
    "test_rows",
    "test_runtime_bindings_perf",
    "test_sancho",
    "test_shutdown",
    "test_sql",
    "test_sql_create_table_as",
    "test_sql_dates",
    "test_sql_nested_casts",
    "test_sql_structs",
    "test_stats_expr",
    "test_stream_inputs",
    "test_string_and_list_aggregates",
    "test_text_expr",
    "test_time_bucket",
    "test_waiting_streams",
    "test_window",
    "test_window_join",
)


def validate_checks(path, *, platform=None, macos=None, abi=FULL_SUITE_ABI):
    if platform is None:
        platform = "darwin" if macos else "linux"
    require(platform in EXPECTED_SKIPS, f"unsupported platform: {platform}")
    suites = ET.parse(path).getroot().findall("testsuite")
    require(len(suites) == 1, "expected one JUnit suite")
    suite, = suites
    counts = {key: int(suite.attrib[key]) for key in ["tests", "errors", "failures", "skipped"]}
    skips = [(case.get("classname", "").rsplit(".", 1)[-1], case.get("name"), skip.get("message"))
             for case in suite.findall("testcase") for skip in case.findall("skipped")]
    expected = EXPECTED_SKIPS[platform]
    modules = {part for case in suite.findall("testcase") for part in case.get("classname", "").split(".")
               if part.startswith("test_")}
    wanted = (set(BINDING_TESTS) if abi != FULL_SUITE_ABI else
              {path.stem for path in (Path(__file__).resolve().parents[1] / "tests/python").glob("test_*.py")})
    require(modules == wanted, f"other test files ran than expected: {sorted(modules ^ wanted)}")
    expected = {skip for skip in expected if skip[0] in modules}
    require(counts["failures"] == counts["errors"] == 0 and counts["tests"] > counts["skipped"],
            "JUnit contains failed checks or no passing tests")
    if not (counts["skipped"] == len(skips) == len(expected) and set(skips) == expected):
        extra = sorted(set(skips) - expected, key=str)
        missing = sorted(expected - set(skips), key=str)
        details = []
        if extra:
            details.append(f"extra={extra}")
        if missing:
            details.append(f"missing={missing}")
        if not details:
            details.append(f"actual={skips}")
        raise ValueError("unexpected JUnit skips: " + ", ".join(details))
    return counts


def validate_artifacts(wheel, module_name, module_hash):
    directory = artifact_directory(wheel.parent / "evidence", wheel)
    require((directory / "artifact.json").is_file(), "missing wheel artifacts")
    record = json.loads((directory / "artifact.json").read_text())
    require(record["outcome"] == "passed"
            and record["wheel"] == dict(name=wheel.name, sha256=digest(wheel))
            and record["module"] == dict(name=module_name, sha256=module_hash),
            "artifact image identity or outcome differs")
    require(set(record["reports"]) == {"CMakeCache.txt", "build.ninja", "rules.ninja", "checks.xml"},
            "incomplete wheel reports")
    for name, expected in record["reports"].items():
        require((directory / name).is_file() and digest(directory / name) == expected,
                f"wheel report differs: {name}")
    counts = validate_checks(directory / "checks.xml", platform=wheel_platform_os(wheel.name),
                             abi=wheel.name.split("-")[-3])
    return directory, record, counts


def driver_digest(archive):
    """The hash of the ADBC driver of Windows, which is a file of its own with the whole engine and nothing of Python."""
    data = bytearray(archive.read("quixote/quixote_adbc.dll"))
    if data[:2] == b"MZ":
        stamp = struct.unpack_from("<I", data, 0x3C)[0] + 8  # The time of the build in the PE header.
        data[stamp:stamp + 4] = bytes(4)
    return hashlib.sha256(data).hexdigest()


def retire_images(output):
    records = sorted((output / "evidence").glob("*/artifact.json"))
    require(records, "no wheel artifacts to retire")
    images = []
    tested = {}
    for path in records:
        record = json.loads(path.read_text())
        if record["outcome"] == "built":
            continue
        name = record["wheel"]["name"]
        require(Path(name).name == name, "invalid captured wheel name")
        wheel = output / name
        require(wheel.is_file() and digest(wheel) == record["wheel"]["sha256"],
                "canonical wheel differs")
        suffix = native_module_suffix(wheel.name)
        with zipfile.ZipFile(wheel) as archive:
            native, = [n for n in archive.namelist() if n.startswith("quixote/_native.") and n.endswith(suffix)]
            module_hash = hashlib.sha256(archive.read(native)).hexdigest()
        directory, record, _ = validate_artifacts(wheel, Path(native).name, module_hash)
        tested[directory.name] = (wheel, module_hash)
        for name, expected in [(wheel.name, record["wheel"]["sha256"]),
                               (Path(native).name, module_hash)]:
            image = directory / name
            require(image.is_file() and digest(image) == expected, "captured image differs")
            images.append(image)
    require(tested, "no successful wheel checks to retire")
    for path in records:
        record = json.loads(path.read_text())
        if record["outcome"] != "built":
            continue
        require(path.parent.name.removesuffix("-built") in tested, "built image has no successful check")
        canonical, expected_hash = tested[path.parent.name.removesuffix("-built")]
        image = path.parent / record["wheel"]["name"]
        require(image.parent == path.parent and image.is_file()
                and digest(image) == record["wheel"]["sha256"], "built wheel differs")
        suffix = native_module_suffix(image.name)
        with zipfile.ZipFile(image) as archive:
            native, = [n for n in archive.namelist() if n.startswith("quixote/_native.") and n.endswith(suffix)]
            raw_hash = hashlib.sha256(archive.read(native)).hexdigest()
        if raw_hash == expected_hash:
            record["canonical_module"] = dict(wheel=canonical.name, member=native, sha256=raw_hash)
            temporary = path.with_suffix(".json.tmp")
            temporary.write_text(json.dumps(record, indent=2) + "\n")
            temporary.replace(path)
            images.append(image)
    # Validate the entire host matrix before retiring any image; failures keep all images.
    for image in images:
        image.unlink()


def write_manifest(source, artifacts, output):
    from packaging.utils import canonicalize_name, parse_wheel_filename
    from packaging.version import Version
    source_hash = hashlib.sha256(source.read_bytes()).hexdigest()
    with tarfile.open(source) as archive:
        metadata, = [m for m in archive.getmembers() if Path(m.name).parts[1:] == ("pyproject.toml",)]
        project = tomllib.loads(archive.extractfile(metadata).read().decode())["project"]
    version = Version(project["version"])
    expected = set(EXPECTED_CELLS)
    wheels = sorted(p for p in artifacts.rglob("*.whl") if "evidence" not in p.relative_to(artifacts).parts)
    require(len(wheels) == len(expected), f"expected exactly {len(expected)} wheels")
    sources, receipts = [], []
    for log in sorted(artifacts.rglob("*.log")):
        for line in log.read_text().splitlines():
            if line.startswith("QUIXOTE_WHEEL_SOURCE "):
                sources.append(json.loads(line.split(" ", 1)[1]))
            elif line.startswith("QUIXOTE_WHEEL_INTEROP_OK "):
                receipts.append(json.loads(line.split(" ", 1)[1]))
    require(len(sources) == len(EXPECTED_PLATFORMS) and all(row == dict(name=source.name, sha256=source_hash)
                                                            for row in sources), "source identities do not match")
    by_hash = {row["module_sha256"]: row for row in receipts}
    require(len(receipts) == len(by_hash) == len(EXPECTED_CELLS),
            f"expected {len(EXPECTED_CELLS)} distinct execution receipts")
    cells, engines = [], {}
    for wheel in wheels:
        name, wheel_version, _, tags = parse_wheel_filename(wheel.name)
        require(name == canonicalize_name(project["name"]) and wheel_version == version,
                f"wheel name/version mismatch: {wheel.name}")
        matching = {(tag.abi, tag.platform) for tag in tags} & expected
        require(len(matching) == 1, f"unexpected wheel tags: {wheel.name}")
        cell, = matching
        expected.remove(cell)
        abi, platform = cell
        require(all(tag.interpreter == tag.abi == abi for tag in tags), "unexpected interpreter ABI")
        allowed = {platform} | ({platform.replace("_2_28_", "_2_27_")} if platform.startswith("manylinux") else set())
        require(all(tag.platform in allowed for tag in tags), "unexpected platform tag")
        suffix = ".pyd" if platform.startswith("win_") else ".so"
        with zipfile.ZipFile(wheel) as archive:
            names = archive.namelist()
            native = [name for name in names if name.startswith("quixote/_native.") and name.endswith(suffix)]
            require(len(native) == 1, "expected exactly one native engine module")
            module_hash = hashlib.sha256(archive.read(native[0])).hexdigest()
            require(module_hash in by_hash, "wheel payload does not match an execution receipt")
            receipt = by_hash.pop(module_hash)
            require(Version(receipt["version"]) == version, "native version mismatch")
            runtime = "cp" + receipt["python"].split()[0].rsplit(".", 1)[0].replace(".", "")
            require(runtime == abi, "receipt interpreter mismatch")
            _, record, checks = validate_artifacts(wheel, Path(native[0]).name, module_hash)
            require(checks == receipt["checks"], "JUnit and execution receipt differ")
            info, = [name for name in names if name.endswith(".dist-info/METADATA")]
            metadata = BytesParser().parsebytes(archive.read(info))
            require(canonicalize_name(metadata.get("Name", "")) == name
                    and Version(metadata["Version"]) == version
                    and metadata["Requires-Python"] == project["requires-python"]
                    and not metadata.get_all("Requires-Dist"), "wheel metadata mismatch")
            wheel_info = BytesParser().parsebytes(archive.read((Path(info).parent / "WHEEL").as_posix()))
            require(set(wheel_info.get_all("Tag", [])) == {str(tag) for tag in tags},
                    "filename and WHEEL tags disagree")
            windows = platform.startswith("win_")
            required = {"quixote/__init__.pyi", "quixote/py.typed"} | ({"quixote/quixote_adbc.dll"} if windows else set())
            required.update("quixote/licenses/" + name for name in [
                "adbc-LICENSE.txt", "adbc-NOTICE.txt", "arrow-LICENSE.txt",
                "arrow-NOTICE.txt", "nanoarrow-LICENSE.txt", "nanoarrow-NOTICE.txt", "nanobind.txt",
                "thrift-LICENSE.txt", "thrift-NOTICE.txt", "unicode-LICENSE.txt", "zstd-LICENSE.txt",
                "brotli-LICENSE.txt"])
            required.update((Path(info).parent / "licenses" / name).as_posix() for name in ["LICENSE", "NOTICE"])
            require(required <= set(names), "wheel is missing stubs/notices")
            engine = driver_digest(archive) if windows else record["engine"]
            require(engine and engines.setdefault(platform, engine) == engine,
                    f"{wheel.name} holds another engine than the wheel that ran all tests")
        cells.append(dict(abi=abi, platform=platform, wheel=wheel.name,
                          sha256=hashlib.sha256(wheel.read_bytes()).hexdigest(),
                          module_sha256=module_hash, checks=checks))
    require(not expected and not by_hash, "incomplete wheel/receipt matrix")
    result = dict(source=dict(name=source.name, sha256=source_hash), version=str(version), cells=cells)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x") as stream:
        json.dump(result, stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--source", type=Path)
    mode.add_argument("--capture-built", type=Path)
    mode.add_argument("--validate-checks", type=Path)
    parser.add_argument("--artifacts", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--build-dir", type=Path)
    parser.add_argument("--platform", choices=sorted(EXPECTED_SKIPS))
    args = parser.parse_args()
    try:
        if args.validate_checks:
            if args.platform is None:
                parser.error("--validate-checks requires --platform")
            validate_checks(args.validate_checks, platform=args.platform)
        elif args.capture_built:
            if args.artifacts is None or args.build_dir is None:
                parser.error("--capture-built requires --artifacts and --build-dir")
            capture_artifacts(args.artifacts, args.capture_built, args.build_dir, outcome="built")
        else:
            if args.artifacts is None or args.output is None:
                parser.error("--source requires --artifacts and --output")
            write_manifest(args.source, args.artifacts, args.output)
    except ValueError as error:
        parser.error(str(error))
