"""Exercise the experiment CLI with real processes and disposable artifacts."""
import json
import hashlib
import fcntl
import os
from pathlib import Path
import signal
import subprocess
import sys
import select

import pytest


RUNNER = Path(__file__).resolve().parents[2] / "scripts/experiment.py"


def invoke(*args):
    return subprocess.run(
        ["uv", "run", "--no-project", "--python", sys.executable,
         "python", str(RUNNER), *map(str, args)],
        capture_output=True, text=True, timeout=30)


@pytest.fixture
def experiment(tmp_path):
    probe = tmp_path / "probe"
    probe.write_text('''#!/bin/sh
test "$1" = "value with spaces" || exit 7
printf '{"result_sum":43,"long_elapsed_s":%s,"cpu_s":8,"held_bytes":64}\n' "$WALL"
''')
    probe.chmod(0o755)
    paths = tmp_path / "paths.toml"
    paths.write_text(f'''[paths]
repo = "{tmp_path}"
build_directory = "{tmp_path}"
work = "{tmp_path}"
''')
    plan = tmp_path / "plan.toml"
    plan.write_text('''[measure]
blocks = 2
seed = 73
timeout = 10
launch = "$work/launch"
baseline = "control"
candidate = "candidate"

[measure.variants.control]
image = "$work/probe"
environment = { WALL = "4" }

[measure.variants.candidate]
image = "$work/probe"
environment = { WALL = "2" }

[[measure.cases]]
name = "literal"
argv = ["value with spaces"]
expect = { result_sum = 43 }
''')
    return tmp_path, plan, paths


def test_prepared_measurements_run_without_rearchiving(experiment):
    work, plan, paths = experiment
    probe = work / 'probe'
    probe.write_text(probe.read_text().replace('#!/bin/sh\n',
                     f'#!/bin/sh\nprintf x >> "{work}/calls"\n', 1))
    runs = work / 'runs'
    prepared = invoke('run', plan, '--paths', paths, '--output', runs, '--prepare-only')
    assert prepared.returncode == 0, prepared.stderr
    assert not (work / 'calls').exists()
    capsule = runs / 'images.tar.zst'
    before = (capsule.stat().st_mtime_ns, hashlib.sha256(capsule.read_bytes()).hexdigest())
    result = invoke('run', plan, '--paths', paths, '--output', runs, '--prepared')
    assert result.returncode == 0, result.stderr
    assert (work / 'calls').read_text() == 'xxxx'
    assert before == (capsule.stat().st_mtime_ns, hashlib.sha256(capsule.read_bytes()).hexdigest())
    summary = invoke('summarize', plan, '--paths', paths, '--runs', runs)
    assert summary.returncode == 0, summary.stderr
    assert json.loads(summary.stdout)['comparisons'][0]['speed']['median'] == 2
    repeated = invoke('run', plan, '--paths', paths, '--output', runs, '--prepared')
    assert repeated.returncode != 0 and 'already started' in repeated.stderr
    assert (work / 'calls').read_text() == 'xxxx'


def test_check_reserves_storage_before_launch(experiment):
    work, _, paths = experiment
    budget = (16 if os.environ.get('GITHUB_ACTIONS') == 'true' else 80) * 1024 ** 3
    plan = work / 'reserved.toml'
    plan.write_text(f'''[[check]]
name="capture"
cwd="$work"
reserve_bytes={budget}
argv=["touch","$work/called"]
''')
    result = invoke('check', plan, '--paths', paths, '--output', work / 'checks')
    assert result.returncode != 0
    assert 'build budget exceeded' in result.stderr
    assert not (work / 'called').exists()


@pytest.mark.parametrize('changed', ['image', 'recipe'])
def test_prepared_measurements_reject_changed_inputs_before_launch(experiment, changed):
    work, plan, paths = experiment
    probe = work / 'probe'
    probe.write_text(probe.read_text().replace('#!/bin/sh\n',
                     f'#!/bin/sh\nprintf x >> "{work}/calls"\n', 1))
    runs = work / 'runs'
    prepared = invoke('run', plan, '--paths', paths, '--output', runs, '--prepare-only')
    assert prepared.returncode == 0, prepared.stderr
    target = probe if changed == 'image' else plan
    target.write_text(target.read_text() + '\n# changed after preparation\n' if changed == 'image'
                      else target.read_text().replace('WALL = "2"', 'WALL = "3"'))
    result = invoke('run', plan, '--paths', paths, '--output', runs, '--prepared')
    assert result.returncode != 0 and 'prepared measurement differs' in result.stderr
    assert not (work / 'calls').exists()


def test_prepared_measurements_do_not_restart_a_failed_matrix(experiment):
    work, plan, paths = experiment
    probe = work / 'probe'
    probe.write_text(probe.read_text().replace('#!/bin/sh\n',
                     f'#!/bin/sh\nprintf x >> "{work}/calls"\n'
                     f'test ! -e "{work}/fail" || exit 8\n', 1))
    runs = work / 'runs'
    prepared = invoke('run', plan, '--paths', paths, '--output', runs, '--prepare-only')
    assert prepared.returncode == 0, prepared.stderr
    (work / 'fail').touch()
    failed = invoke('run', plan, '--paths', paths, '--output', runs, '--prepared')
    assert failed.returncode != 0 and (work / 'calls').read_text() == 'x'
    (work / 'fail').unlink()
    repeated = invoke('run', plan, '--paths', paths, '--output', runs, '--prepared')
    assert repeated.returncode != 0 and 'already started' in repeated.stderr
    assert (work / 'calls').read_text() == 'x'


@pytest.fixture
def cancellation_experiment(experiment):
    work, plan, paths = experiment
    fields = dict(attempted_queries=1, cancelled_queries=1, completed_queries=0,
                  cancel_samples=[dict(index=0, issue_ns=1000, scheduled_ns=15000,
                                       request_begin_ns=15000, request_return_ns=16000,
                                       observed_ns=27000, released_ns=34000, outcome='cancelled')])
    probe = work / 'probe'
    probe.write_text(probe.read_text().replace('"held_bytes":64}',
                     '"held_bytes":64,' + json.dumps(fields)[1:]))
    return work, plan, paths


def test_cancellation_reports_keep_request_and_observed_latencies(cancellation_experiment):
    work, plan, paths = cancellation_experiment
    runs = work / 'runs'
    run = invoke('run', plan, '--paths', paths, '--output', runs)
    assert run.returncode == 0, run.stderr
    run = invoke('summarize', plan, '--paths', paths, '--runs', runs)
    assert run.returncode == 0, run.stderr
    summary = json.loads(run.stdout)
    assert summary['comparisons'] == [] and summary['cancellation'] is True
    row = summary['measurements'][0]
    assert 'cancellation' in row, row
    blocks = row['cancellation']
    assert len(blocks) == 2
    assert all(b['cancelled'] == 1 and b['completed'] == 0 and
               b['cancelled_us']['request_us']['median'] == 1 and
               b['cancelled_us']['observed_us']['p99'] == 12 and
               b['cancelled_us']['released_us']['median'] == 19 for b in blocks)
    output = work / 'report'
    run = invoke('report', plan, '--paths', paths, '--runs', runs, '--output', output)
    assert run.returncode == 0, run.stderr
    assert '| Case | Variant | Block | Cancelled | Completed | Request median (us) | Request p99 (us) | Observed p99 (us) |' in run.stdout
    assert '| literal | control | 0 | 1 | 0 | 1.000 | 1.000 | 12.000 |' in run.stdout


def test_cancellation_cohort_tail_starts_after_last_caller(cancellation_experiment):
    work, plan, paths = cancellation_experiment
    samples = [
        dict(index=0, issue_ns=1000, scheduled_ns=15000, request_begin_ns=15000,
             request_return_ns=16000, observed_ns=27000, released_ns=34000, outcome='cancelled'),
        dict(index=1, issue_ns=2000, scheduled_ns=15000, request_begin_ns=15000,
             request_return_ns=16000, observed_ns=32000, released_ns=34000, outcome='cancelled'),
        dict(index=2, issue_ns=40000, scheduled_ns=45000, request_begin_ns=45000,
             request_return_ns=46000, observed_ns=60000, released_ns=70000, outcome='cancelled'),
        dict(index=3, issue_ns=41000, scheduled_ns=45000, request_begin_ns=45000,
             request_return_ns=46000, observed_ns=65000, released_ns=70000, outcome='cancelled'),
    ]
    fields = dict(result_sum=43, cpu_s=8, held_bytes=64, attempted_queries=4,
                  cancelled_queries=4, completed_queries=0, cancel_samples=samples)
    (work / 'probe').write_text(
        '#!/bin/sh\nprintf \'' + json.dumps(fields)[:-1] +
        ', "long_elapsed_s":%s}\\n\' "$WALL"\n')
    runs = work / 'runs'
    run = invoke('run', plan, '--paths', paths, '--output', runs)
    assert run.returncode == 0, run.stderr
    replay = invoke('summarize', plan, '--paths', paths, '--runs', runs)
    assert replay.returncode == 0, replay.stderr
    report = json.loads(replay.stdout)
    for row in report['measurements']:
        for block in row['cancellation']:
            assert block['cohort_tail_us'] == dict(count=2, median=3.5, p99=5, max=5)


@pytest.mark.parametrize('before,after', [
    ('"request_return_ns": 16000', '"request_return_ns": 14000'),
    ('"observed_ns": 27000', '"observed_ns": 500'),
    ('"released_ns": 34000', '"released_ns": 26000'),
    ('"index": 0', '"index": 1'),
    ('"outcome": "cancelled"', '"outcome": "failed"'),
    ('"attempted_queries": 1', '"attempted_queries": 2'),
])
def test_cancellation_measurements_reject_invalid_samples(cancellation_experiment, before, after):
    work, plan, paths = cancellation_experiment
    probe = work / 'probe'
    probe.write_text(probe.read_text().replace(before, after))
    run = invoke('run', plan, '--paths', paths, '--output', work / 'runs')
    assert run.returncode != 0 and 'cancellation' in run.stderr.lower(), run.stderr


def test_completed_result_cannot_be_released_before_the_cancel_call(cancellation_experiment):
    work, plan, paths = cancellation_experiment
    probe = work / 'probe'
    text = probe.read_text().replace('"cancelled_queries": 1', '"cancelled_queries": 0')
    text = text.replace('"completed_queries": 0', '"completed_queries": 1')
    text = text.replace('"outcome": "cancelled"', '"outcome": "completed"')
    text = text.replace('"request_begin_ns": 15000', '"request_begin_ns": 35000')
    text = text.replace('"request_return_ns": 16000', '"request_return_ns": 36000')
    text = text.replace('"released_ns": 34000', '"released_ns": 33000')
    probe.write_text(text)
    run = invoke('run', plan, '--paths', paths, '--output', work / 'runs')
    assert run.returncode != 0 and 'cancellation' in run.stderr.lower(), run.stderr


def test_check_steps_use_the_current_output_directory(experiment):
    work, plan, paths = experiment
    plan.write_text('''[[check]]
name = "first"
cwd = "$work"
argv = ["$work/probe", "value with spaces"]
environment = { WALL = "4" }
[[check]]
name = "read-receipt"
cwd = "$work"
argv = ["cat", "$output/first.json"]
''')
    output = work / "current-check"
    run = invoke("check", plan, "--paths", paths, "--output", output)
    assert run.returncode == 0, run.stderr
    read = json.loads((output / "read-receipt.json").read_text())
    first = json.loads(read["stdout"])
    assert first["pid"] > 0 and json.loads(first["stdout"])["result_sum"] == 43
    assert read["command"] == ["cat", str(output / "first.json")]


def test_failed_step_keeps_output_that_is_not_utf8(experiment):
    # A failing parser test can print the damaged bytes just before the sanitizer's report.
    work, plan, paths = experiment
    plan.write_text('''[[check]]
name = "report"
cwd = "$work"
argv = ["sh", "-c", 'printf "\\377\\nERROR: AddressSanitizer\\n" >&2; exit 1']
''')
    output = work / "failed-check"
    run = invoke("check", plan, "--paths", paths, "--output", output)
    assert run.returncode != 0 and "unexpected result" in run.stderr
    receipt = json.loads((output / "report.json").read_text())
    assert receipt["returncode"] == 1
    assert receipt["stderr"] == "\\xff\nERROR: AddressSanitizer\n"


def test_measurement_reuses_cases_and_refuses_changed_source(experiment):
    work, plan, paths = experiment
    probe = work / "probe"
    probe.write_text(probe.read_text().replace('test "$1" = "value with spaces" || exit 7',
        'test "$1" = "value with spaces" || exit 7\n'
        'if test "$#" = 2; then test "$2" = "$PWD/shared-input" || exit 9; fi'))
    cases = work / "cases.toml"
    cases.write_text('''[[measure.cases]]
name = "shared"
argv = ["value with spaces", "$work/shared-input"]
expect = { result_sum = 43 }
''')
    plan.write_text(plan.read_text().replace('[measure]',
        '[measure]\ncases_from = "cases.toml"', 1))
    runs = work / "runs"
    run = invoke("run", plan, "--paths", paths, "--output", runs)
    assert run.returncode == 0, run.stderr
    replay = invoke("summarize", plan, "--paths", paths, "--runs", runs)
    assert replay.returncode == 0, replay.stderr
    summary = json.loads(replay.stdout)
    assert summary["processes"] == 8
    assert {row["case"] for row in summary["comparisons"]} == {"shared", "literal"}
    shared = json.loads((runs / "0-shared-candidate.json").read_text())
    assert shared["command"][-1] == str(work / "shared-input")
    assert json.loads(shared["stdout"])["result_sum"] == 43
    cases.write_text(cases.read_text().replace('43', '99'))
    changed = invoke("summarize", plan, "--paths", paths, "--runs", runs)
    assert changed.returncode != 0 and "case source differs" in changed.stderr


def test_shared_case_names_cannot_replace_local_work(experiment):
    work, plan, paths = experiment
    (work / "cases.toml").write_text('''[[measure.cases]]
name = "literal"
argv = ["value with spaces"]
expect = { result_sum = 99 }
''')
    plan.write_text(plan.read_text().replace('[measure]',
        '[measure]\ncases_from = "cases.toml"', 1))
    runs = work / "runs"
    run = invoke("run", plan, "--paths", paths, "--output", runs)
    assert run.returncode != 0 and "distinct cases" in run.stderr
    assert not runs.exists()


def test_writer_wall_field_is_used_for_measurement_and_replay(experiment):
    work, plan, paths = experiment
    probe = work / "probe"
    probe.write_text(probe.read_text().replace("long_elapsed_s", "wall_s"))
    plan.write_text(plan.read_text().replace(
        'image = "$work/probe"', 'image = "$work/probe"\nwall_field = "wall_s"'))
    runs = work / "writer-runs"
    measured = invoke("run", plan, "--paths", paths, "--output", runs)
    assert measured.returncode == 0, measured.stderr
    replayed = invoke("summarize", plan, "--paths", paths, "--runs", runs)
    assert replayed.returncode == 0, replayed.stderr
    row = json.loads(replayed.stdout)["comparisons"][0]
    assert row["speed"]["pairs"] == [2, 2] and row["cpu"]["pairs"] == [1, 1]


def test_measurement_variant_appends_resource_arguments(experiment):
    work, plan, paths = experiment
    (work / "probe").write_text('''#!/bin/sh
test "$1" = "value with spaces" || exit 7
workers=2
if test "$#" != 1; then
  test "$#" = 2 && test "$2" = "--cpu=3" || exit 9
  workers=3
fi
printf '{"result_sum":43,"long_elapsed_s":%s,"cpu_s":8,"held_bytes":64,"cpu_threads":%s}\\n' "$WALL" "$workers"
''')
    text = plan.read_text().replace('[measure.variants.candidate]',
        '[measure.variants.candidate]\nappend = ["--cpu=3"]\nexpect = { cpu_threads = 3 }')
    plan.write_text(text)
    runs = work / "runs"
    result = invoke("run", plan, "--paths", paths, "--output", runs)
    assert result.returncode == 0, result.stderr
    replay = invoke("summarize", plan, "--paths", paths, "--runs", runs)
    assert replay.returncode == 0, replay.stderr
    assert json.loads(replay.stdout)["processes"] == 4


def test_variant_executes_its_control_arguments(experiment):
    work, plan, paths = experiment
    control = work / "other-probe"
    control.write_text('''#!/bin/sh
test "$#" = 2 && test "$1" = "--threads=5" && test "$2" = "value with spaces" || exit 9
printf '{"result_sum":43,"long_elapsed_s":2,"cpu_s":4,"held_bytes":64}\\n'
''')
    control.chmod(0o755)
    plan.write_text(plan.read_text().replace(
        '[measure.variants.candidate]\nimage = "$work/probe"',
        '[measure.variants.candidate]\nimage = "$work/other-probe"\n'
        'argv = ["--threads=5", "value with spaces"]'))
    runs = work / "runs"
    run = invoke("run", plan, "--paths", paths, "--output", runs)
    assert run.returncode == 0, run.stderr
    replay = invoke("summarize", plan, "--paths", paths, "--runs", runs)
    assert replay.returncode == 0, replay.stderr
    row, = json.loads(replay.stdout)["comparisons"]
    assert row["speed"]["pairs"] == [2, 2]
    assert row["cpu"]["pairs"] == [0.5, 0.5]


@pytest.fixture
def split_cpu_experiment(experiment):
    work, plan, paths = experiment
    probe = work / "split-probe"
    probe.write_text('''#!/bin/sh
test "$#" = 1 && test "$1" = "value with spaces" || exit 9
printf '{"result_sum":43,"long_elapsed_s":2,"user_cpu_s":%s,"system_cpu_s":%s}\\n' "$CPU_USER" "$CPU_SYSTEM"
''')
    probe.chmod(0o755)
    plan.write_text(plan.read_text().replace(
        '[measure.variants.candidate]\nimage = "$work/probe"\nenvironment = { WALL = "2" }',
        '[measure.variants.candidate]\nimage = "$work/split-probe"\n'
        'cpu_fields = ["user_cpu_s", "system_cpu_s"]\n'
        'memory_accounting = "unavailable"\n'
        'environment = { CPU_USER = "1", CPU_SYSTEM = "3" }'))
    return work, plan, paths


@pytest.mark.parametrize("user, system", [(1, 3), (0, 4)])
def test_split_cpu_counters_preserve_raw_receipts(split_cpu_experiment, user, system):
    work, plan, paths = split_cpu_experiment
    plan.write_text(plan.read_text().replace('CPU_USER = "1", CPU_SYSTEM = "3"',
                                            f'CPU_USER = "{user}", CPU_SYSTEM = "{system}"'))
    runs = work / "runs"
    run = invoke("run", plan, "--paths", paths, "--output", runs)
    assert run.returncode == 0, run.stderr
    receipt = json.loads((runs / "0-literal-candidate.json").read_text())
    assert json.loads(receipt["stdout"]) == {
        "result_sum": 43, "long_elapsed_s": 2, "user_cpu_s": user, "system_cpu_s": system}
    report = invoke("report", plan, "--paths", paths, "--runs", runs,
                    "--output", work / "report")
    assert report.returncode == 0, report.stderr
    summary = json.loads((work / "report/summary.json").read_text())
    row, = summary["comparisons"]
    assert row["cpu"]["pairs"] == [0.5, 0.5]
    assert row["held_bytes"] == {"comparable": False, "candidate": None, "control": [64, 64]}


@pytest.mark.parametrize("counter", ["-1", "NaN", "true"])
def test_split_cpu_rejects_invalid_components(split_cpu_experiment, counter):
    work, plan, paths = split_cpu_experiment
    plan.write_text(plan.read_text().replace('CPU_USER = "1"', f'CPU_USER = "{counter}"'))
    run = invoke("run", plan, "--paths", paths, "--output", work / "runs")
    assert run.returncode != 0 and "invalid CPU counter user_cpu_s" in run.stderr


def test_replay_rejects_changed_cpu_measurement_contract(experiment):
    work, plan, paths = experiment
    probe = work / "probe"
    probe.write_text(probe.read_text().replace('"cpu_s":8,',
        '"cpu_s":8,"user_cpu_s":1,"system_cpu_s":3,'))
    text = plan.read_text().replace('[measure.variants.candidate]',
        '[measure.variants.candidate]\ncpu_fields = ["user_cpu_s", "system_cpu_s"]')
    plan.write_text(text)
    runs = work / "runs"
    run = invoke("run", plan, "--paths", paths, "--output", runs)
    assert run.returncode == 0, run.stderr
    plan.write_text(text.replace('["user_cpu_s", "system_cpu_s"]', '["user_cpu_s"]'))
    report = invoke("report", plan, "--paths", paths, "--runs", runs,
                    "--output", work / "report")
    assert report.returncode != 0 and "measurement contract differs" in report.stderr
    assert not (work / "report").exists()


def test_report_compares_every_variant_and_preserves_evidence(experiment):
    work, plan, paths = experiment
    (work / "probe").write_text('''#!/bin/sh
test "$1" = "value with spaces" || exit 7
printf '{"result_sum":43,"long_elapsed_s":%s,"cpu_s":%s,"held_bytes":%s,"short_samples":[{"scheduled_us":100000,"submitted_s":0.2,"completed_s":%s,"during_long":true}]}\\n' "$WALL" "$CPU" "$HELD" "$COMPLETED"
''')
    text = plan.read_text().replace(
        'environment = { WALL = "4" }',
        'environment = { WALL = "4", CPU = "8", HELD = "64", COMPLETED = "0.6" }')
    text = text.replace('environment = { WALL = "2" }',
        'environment = { WALL = "2", CPU = "4", HELD = "32", COMPLETED = "0.4" }')
    text = text.replace('[[measure.cases]]', '''[measure.variants.slower]
image = "$work/probe"
environment = { WALL = "8", CPU = "16", HELD = "0", COMPLETED = "1.0" }
memory_accounting = "unavailable"

[[measure.cases]]''')
    text += '''expect_held_bytes = { control = 64, candidate = 32 }
shorts = { count = 1, start_us = 100000, period_us = 0, all_overlap = true }
'''
    plan.write_text(text)
    runs = work / "runs"
    result = invoke("run", plan, "--paths", paths, "--output", runs)
    assert result.returncode == 0, result.stderr
    original = {path.name: path.read_bytes() for path in runs.iterdir() if path.is_file()}
    output = work / "report"
    report = invoke("report", plan, "--paths", paths, "--runs", runs, "--output", output)
    assert report.returncode == 0, report.stderr
    summary = json.loads((output / "summary.json").read_text())
    assert summary["processes"] == 6
    faster, slower = summary["comparisons"]
    assert (faster["control"], faster["candidate"], faster["case"]) == ("control", "candidate", "literal")
    assert faster["speed"] == {"median": 2.0, "pairs": [2.0, 2.0]}
    assert faster["cpu"] == {"median": 0.5, "pairs": [0.5, 0.5]}
    assert faster["p99"]["median"] == pytest.approx(0.5)
    assert faster["scheduled_p99"]["median"] == pytest.approx(0.6)
    assert faster["held_bytes"] == {"comparable": True, "candidate": [32, 32], "control": [64, 64]}
    assert (slower["control"], slower["candidate"], slower["case"]) == ("control", "slower", "literal")
    assert slower["speed"] == {"median": 0.5, "pairs": [0.5, 0.5]}
    assert slower["cpu"] == {"median": 2.0, "pairs": [2.0, 2.0]}
    assert slower["held_bytes"] == {"comparable": False, "candidate": None, "control": [64, 64]}
    assert summary["measurements"][1]["p99_s"]["samples"] == pytest.approx([0.2, 0.2])
    assert summary["measurements"][1]["scheduled_p99_s"]["samples"] == pytest.approx([0.3, 0.3])
    markdown = (output / "report.md").read_text()
    assert "| literal | candidate | 2.000 | 2/2 | 0.500 | 0.500 | 0.600 | 64 → 32 |" in markdown
    assert "| literal | slower | 0.500 | 0/2 | 2.000 | 2.000 | 1.800 | unavailable |" in markdown
    assert report.stdout == markdown
    assert {path.name: path.read_bytes() for path in runs.iterdir() if path.is_file()} == original
    repeated = invoke("report", plan, "--paths", paths, "--runs", runs, "--output", output)
    assert repeated.returncode != 0 and "File exists" in repeated.stderr
    assert (output / "report.md").read_text() == markdown


def test_report_keeps_service_and_launch_delay_on_the_same_tail_query(experiment):
    work, plan, paths = experiment
    (work / "probe").write_text('''#!/bin/sh
printf '{"result_sum":43,"long_elapsed_s":4,"cpu_s":8,"held_bytes":64,"short_samples":[{"scheduled_us":100000,"submitted_s":0.1,"completed_s":0.15,"during_long":true},{"scheduled_us":200000,"submitted_s":0.29,"completed_s":0.30,"during_long":true}]}\\n'
''')
    plan.write_text(plan.read_text() +
        '\nshorts = { count = 2, start_us = 100000, period_us = 100000, all_overlap = true }\n')
    runs = work / "runs"
    result = invoke("run", plan, "--paths", paths, "--output", runs)
    assert result.returncode == 0, result.stderr
    result = invoke("report", plan, "--paths", paths, "--runs", runs, "--output", work / "report")
    assert result.returncode == 0, result.stderr
    summary = json.loads((work / "report/summary.json").read_text())
    row = summary["measurements"][0]
    assert row["p99_s"]["samples"] == pytest.approx([.05, .05])
    assert row["scheduled_p99_s"]["samples"] == pytest.approx([.10, .10])
    for block in row["short_latency"]:
        assert block["launch_lag_median_s"] == pytest.approx(.045)
        assert block["launch_lag_p99_s"] == pytest.approx(.09)
        actual = block["actual_p99_query"]
        assert actual["index"] == 0
        assert actual["actual_s"] == pytest.approx(.05)
        assert actual["launch_lag_s"] == 0
        assert actual["scheduled_s"] == pytest.approx(.05)
        scheduled = block["scheduled_p99_query"]
        assert scheduled["index"] == 1
        assert scheduled["actual_s"] == pytest.approx(.01)
        assert scheduled["launch_lag_s"] == pytest.approx(.09)
        assert scheduled["scheduled_s"] == pytest.approx(.10)


@pytest.fixture
def caller_wait_experiment(experiment):
    work, plan, paths = experiment
    payload = json.dumps(dict(result_sum=43, long_elapsed_s=4, cpu_s=8,
        held_bytes=64, pid=0, caller_waits=1, short_samples=[
            dict(scheduled_us=1000, submitted_s=.001010, completed_s=.001110,
                 during_long=True, observe_begin_s=.001008, observe_end_s=.001113,
                 caller_tid=11, cpu_begin_ns=1000000, cpu_end_ns=1050000,
                 runqueue_begin_ns=2000000, runqueue_end_ns=2020000,
                 slices_begin=3, slices_end=4),
            dict(scheduled_us=3000, submitted_s=.003020, completed_s=.003220,
                 during_long=True, observe_begin_s=.003018, observe_end_s=.003227,
                 caller_tid=12, cpu_begin_ns=2000000, cpu_end_ns=2080000,
                 runqueue_begin_ns=3000000, runqueue_end_ns=3050000,
                 slices_begin=5, slices_end=6)]))
    (work / "probe").write_text("#!/bin/sh\nprintf '" +
        payload.replace('"pid": 0', '"pid": %s') + "\\n' \"$$\"\n")
    plan.write_text(plan.read_text().replace('blocks = 2', 'blocks = 1').replace(
        '[measure.variants.candidate]', '[measure.variants.candidate]\ncaller_waits = true') +
        '\nshorts = { count = 2, start_us = 1000, period_us = 2000, all_overlap = true }\n')
    runs = work / "runs"
    result = invoke("run", plan, "--paths", paths, "--output", runs)
    assert result.returncode == 0, result.stderr
    return work, plan, paths, runs


def test_report_preserves_joint_caller_wait_components(caller_wait_experiment):
    work, plan, paths, runs = caller_wait_experiment
    result = invoke("report", plan, "--paths", paths, "--runs", runs, "--output", work / "report")
    assert result.returncode == 0, result.stderr
    summary = json.loads((work / "report/summary.json").read_text())
    observed = summary["measurements"][1]["caller_waits"][0]
    assert observed["p99_cpu_s"] == pytest.approx(.000080)
    assert observed["p99_runqueue_s"] == pytest.approx(.000050)
    assert observed["p99_observer_padding_s"] == pytest.approx(.000009)
    assert observed["p99_unassigned_s"] == pytest.approx(.000079)
    slowest = observed["slowest"][0]
    assert (slowest["index"], slowest["caller_tid"]) == (1, 12)
    assert slowest["actual_s"] == pytest.approx(.000200)
    assert slowest["cpu_s"] == pytest.approx(.000080)
    assert slowest["runqueue_s"] == pytest.approx(.000050)
    assert slowest["unassigned_s"] == pytest.approx(.000079)
    assert "marginal p99" in result.stdout


def test_report_keeps_signed_unassigned_caller_time(caller_wait_experiment):
    work, plan, paths, runs = caller_wait_experiment
    path = runs / "0-literal-candidate.json"
    record = json.loads(path.read_text())
    payload = json.loads(record["stdout"])
    payload["short_samples"][0]["cpu_end_ns"] = 1200000
    record["stdout"] = json.dumps(payload)
    path.write_text(json.dumps(record))
    result = invoke("report", plan, "--paths", paths, "--runs", runs, "--output", work / "report")
    assert result.returncode == 0, result.stderr
    summary = json.loads((work / "report/summary.json").read_text())
    slowest = summary["measurements"][1]["caller_waits"][0]["slowest"][1]
    assert slowest["index"] == 0
    assert slowest["unassigned_s"] == pytest.approx(-.000115)


@pytest.mark.parametrize("fault", ["missing", "boolean", "negative", "backward_cpu",
    "backward_queue", "backward_slices", "window", "pid"])
def test_report_rejects_invalid_caller_waits(caller_wait_experiment, fault):
    work, plan, paths, runs = caller_wait_experiment
    path = runs / "0-literal-candidate.json"
    record = json.loads(path.read_text())
    payload = json.loads(record["stdout"])
    sample = payload["short_samples"][0]
    if fault == "missing": del sample["runqueue_end_ns"]
    elif fault == "boolean": sample["cpu_begin_ns"] = True
    elif fault == "negative": sample["runqueue_begin_ns"] = -1
    elif fault == "backward_cpu": sample["cpu_end_ns"] = 0
    elif fault == "backward_queue": sample["runqueue_end_ns"] = 0
    elif fault == "backward_slices": sample["slices_end"] = 0
    elif fault == "window": sample["observe_end_s"] = .001100
    elif fault == "pid": payload["pid"] += 1
    record["stdout"] = json.dumps(payload)
    path.write_text(json.dumps(record))
    result = invoke("report", plan, "--paths", paths, "--runs", runs, "--output", work / "report")
    assert result.returncode != 0 and "caller wait" in result.stderr


def test_variant_replaces_and_replays_a_launcher_argument(experiment):
    work, plan, paths = experiment
    launcher = work / "launcher"
    launcher.write_text('''#!/bin/sh
placement=$1
shift
PLACEMENT="$placement" exec "$@"
''')
    launcher.chmod(0o755)
    paths.write_text(f'prefix = ["{launcher}", "wide"]\n' + paths.read_text())
    probe = work / "probe"
    probe.write_text(probe.read_text().replace(
        '"held_bytes":64}', '"held_bytes":64,"placement":"%s"}').replace(
        '"$WALL"', '"$WALL" "$PLACEMENT"'))
    text = plan.read_text().replace('[measure.variants.control]',
        '[measure.variants.control]\nexpect = { placement = "wide" }').replace(
        '[measure.variants.candidate]', '[measure.variants.candidate]\n'
        'replace = { wide = "local" }\nexpect = { placement = "local" }')
    plan.write_text(text)
    runs = work / "runs"
    run = invoke("run", plan, "--paths", paths, "--output", runs)
    assert run.returncode == 0, run.stderr
    replay = invoke("summarize", plan, "--paths", paths, "--runs", runs)
    assert replay.returncode == 0, replay.stderr
    record = json.loads((runs / "0-literal-candidate.json").read_text())
    assert record["command"][:2] == [str(launcher), "local"]
    assert json.loads(record["stdout"])["placement"] == "local"
    plan.write_text(text.replace('replace = { wide = "local" }',
                                 'replace = { wide = "different" }'))
    mismatch = invoke("summarize", plan, "--paths", paths, "--runs", runs)
    assert mismatch.returncode != 0 and "recorded command or environment differs" in mismatch.stderr
    plan.write_text(text.replace('replace = { wide = "local" }',
                                 'replace = { "$work/launch" = "$work/other" }'))
    redirect = invoke("run", plan, "--paths", paths, "--output", work / "redirected")
    assert redirect.returncode != 0 and "replacement is not an argv element" in redirect.stderr


def test_report_retains_absolute_samples_in_block_order(experiment):
    work, plan, paths = experiment
    runs = work / "runs"
    result = invoke("run", plan, "--paths", paths, "--output", runs, "--blocks", 3)
    assert result.returncode == 0, result.stderr
    for block, wall in enumerate((8, 2, 5)):
        for variant, scale in (("control", 1), ("candidate", 0.5)):
            path = runs / f"{block}-literal-{variant}.json"
            record = json.loads(path.read_text())
            data = json.loads(record["stdout"])
            data.update(long_elapsed_s=wall * scale, cpu_s=wall * scale * 2,
                        elapsed_s=1000)
            record["stdout"] = json.dumps(data)
            path.write_text(json.dumps(record))
    output = work / "report"
    report = invoke("report", plan, "--paths", paths, "--runs", runs,
                    "--output", output, "--blocks", 3)
    assert report.returncode == 0, report.stderr
    summary = json.loads((output / "summary.json").read_text())
    assert summary["comparisons"][0]["speed"]["pairs"] == [2, 2, 2]
    control, candidate = summary["measurements"]
    assert (control["case"], control["variant"]) == ("literal", "control")
    assert control["wall_s"] == {"samples": [8, 2, 5], "min": 2, "median": 5, "max": 8}
    assert control["cpu_s"] == {"samples": [16, 4, 10], "min": 4, "median": 10, "max": 16}
    assert candidate["wall_s"] == {"samples": [4, 1, 2.5], "min": 1, "median": 2.5, "max": 4}
    assert candidate["cpu_s"] == {"samples": [8, 2, 5], "min": 2, "median": 5, "max": 8}
    digest = hashlib.sha256((work / "probe").read_bytes()).hexdigest()
    assert control["image_sha256"] == candidate["image_sha256"] == digest
    assert "| literal | control | 2.000 / 5.000 / 8.000 | 4.000 / 10.000 / 16.000 |" in report.stdout


def test_report_uses_the_selected_control_without_mixed_query_metrics(experiment):
    work, plan, paths = experiment
    runs = work / "runs"
    result = invoke("run", plan, "--paths", paths, "--output", runs, "--seed", 99)
    assert result.returncode == 0, result.stderr
    output = work / "report"
    report = invoke("report", plan, "--paths", paths, "--runs", runs,
                    "--output", output, "--seed", 99, "--baseline", "candidate")
    assert report.returncode == 0, report.stderr
    summary = json.loads((output / "summary.json").read_text())
    row, = summary["comparisons"]
    assert (row["control"], row["candidate"]) == ("candidate", "control")
    assert row["speed"] == {"median": 0.5, "pairs": [0.5, 0.5]}
    assert "| literal | control | 0.500 | 0/2 | 1.000 | — | — | 64 → 64 |" in report.stdout


@pytest.mark.parametrize("fault, diagnostic", [
    ("result", "result_sum: expected 43, got 99"),
    ("command", "recorded command or environment differs"),
    ("incomplete", "incomplete matrix"),
])
def test_report_revalidates_the_recorded_matrix(experiment, fault, diagnostic):
    work, plan, paths = experiment
    runs = work / "runs"
    result = invoke("run", plan, "--paths", paths, "--output", runs)
    assert result.returncode == 0, result.stderr
    receipt = runs / ("complete.json" if fault == "incomplete" else "0-literal-candidate.json")
    record = json.loads(receipt.read_text())
    if fault == "incomplete":
        record["processes"] = 3
    elif fault == "result":
        record["stdout"] = record["stdout"].replace('"result_sum":43', '"result_sum":99')
    else:
        record["command"][-1] = "different arguments"
    receipt.write_text(json.dumps(record))
    output = work / "report"
    report = invoke("report", plan, "--paths", paths, "--runs", runs, "--output", output)
    assert report.returncode != 0 and diagnostic in report.stderr
    assert not output.exists()


@pytest.mark.parametrize("diagnostic, accepted", [("budget exhausted", True), ("wrong failure", False)])
def test_expected_failure_requires_stdout_diagnostic(experiment, diagnostic, accepted):
    work, plan, paths = experiment
    command = ["uv", "run", "--no-project", "--python", sys.executable, "python", "-c",
               "print('budget exhausted'); raise SystemExit(1)"]
    plan.write_text(f'''[[check]]
name = "expected-failure"
cwd = "$work"
argv = {json.dumps(command)}
expect_nonzero = true
stdout_contains = {json.dumps(diagnostic)}
''')
    output = work / "check"
    result = invoke("check", plan, "--paths", paths, "--output", output)
    assert (result.returncode == 0) == accepted, result.stderr
    receipt = json.loads((output / "expected-failure.json").read_text())
    assert receipt["returncode"] == 1
    assert receipt["stdout"] == "budget exhausted\n"


@pytest.mark.parametrize("build_exit", [0, 17])
def test_qualification_checks_only_after_successful_build(experiment, build_exit):
    work, plan, paths = experiment
    (work / "events").write_text("")
    builder = work / "builder.py"
    builder.write_text('''from pathlib import Path
import sys
with Path("events").open("a") as log:
    log.write("build\\n")
Path("artifact").write_text("ready")
raise SystemExit(int(sys.argv[1]))
''')
    checker = work / "checker.py"
    checker.write_text('''from pathlib import Path
with Path("events").open("a") as log:
    log.write("check\\n")
assert Path("artifact").read_text() == "ready"
print("checked ready artifact")
''')
    command = ["uv", "run", "--no-project", "--python", sys.executable, "python"]
    plan.write_text(f'''[[build]]
name = "compile"
cwd = "$work"
argv = {json.dumps([*command, str(builder), str(build_exit)])}
[[check]]
name = "consume"
cwd = "$work"
argv = {json.dumps([*command, str(checker)])}
''')
    output = work / "qualification"
    result = invoke("qualify", plan, "--paths", paths, "--output", output)
    assert (result.returncode == 0) == (build_exit == 0), result.stderr
    build = json.loads((output / "build/compile.json").read_text())
    assert build["returncode"] == build_exit
    assert (work / "events").read_text() == ("build\ncheck\n" if build_exit == 0 else "build\n")
    if build_exit == 0:
        check = json.loads((output / "check/consume.json").read_text())
        assert check["stdout"] == "checked ready artifact\n"


@pytest.mark.parametrize("action", ["build", "check", "qualify"])
@pytest.mark.parametrize("fault", ["changed", "missing"])
def test_steps_reject_changed_pinned_inputs_before_running(experiment, action, fault):
    work, plan, paths = experiment
    pinned = work / "input"
    pinned.write_bytes(b"known input\n")
    expected = hashlib.sha256(pinned.read_bytes()).hexdigest()
    script = work / "consume.py"
    script.write_text('''from pathlib import Path
with Path("events").open("a") as log:
    log.write("ran\\n")
''')
    command = ["uv", "run", "--no-project", "--python", sys.executable,
               "python", str(script)]
    plan.write_text(f'''[inputs]
"$work/input" = "{expected}"
[[build]]
name = "produce"
cwd = "$work"
argv = {json.dumps(command)}
[[check]]
name = "consume"
cwd = "$work"
argv = {json.dumps(command)}
''')
    good = invoke(action, plan, "--paths", paths, "--output", work / "good")
    assert good.returncode == 0, good.stderr
    events = (work / "events").read_text()
    assert events == "ran\n" * (2 if action == "qualify" else 1)

    if fault == "changed":
        pinned.write_bytes(b"different input\n")
    else:
        pinned.unlink()
    bad = invoke(action, plan, "--paths", paths, "--output", work / "bad")
    assert bad.returncode != 0
    assert str(pinned) in bad.stderr
    assert (work / "events").read_text() == events


def test_measurement_waits_for_workspace_maintenance(experiment):
    work, plan, paths = experiment
    output = work / "locked-runs"
    with (work / ".experiment.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH)
        with subprocess.Popen(
            ["uv", "run", "--no-project", "--python", sys.executable,
             "python", str(RUNNER), "run", str(plan), "--paths", str(paths),
             "--output", str(output)], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True,
        ) as process:
            try:
                assert select.select([process.stderr], [], [], 10)[0]
                assert process.stderr.readline().startswith("Waiting for workspace:")
                assert process.poll() is None and not output.exists()
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
            _, stderr = process.communicate(timeout=10)
        assert process.returncode == 0, stderr
    assert len(list(output.glob("*-literal-*.json"))) == 4


def test_pruning_waits_for_workspace_measurement(experiment):
    work, _, paths = experiment
    artifact = work / "scratch-image"
    artifact.write_bytes(b"qualified image")
    archive = work / "evidence.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", work,
                    "--archive", archive, "--include", artifact.name)
    assert frozen.returncode == 0, frozen.stderr
    with (work / ".experiment.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with subprocess.Popen(
            ["uv", "run", "--no-project", "--python", sys.executable,
             "python", str(RUNNER), "prune", "--paths", str(paths),
             "--root", str(work), "--archive", str(archive),
             "--include", artifact.name], stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
        ) as process:
            try:
                assert select.select([process.stderr], [], [], 10)[0]
                assert process.stderr.readline().startswith("Waiting for workspace:")
                assert process.poll() is None and artifact.read_bytes() == b"qualified image"
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
            _, stderr = process.communicate(timeout=10)
        assert process.returncode == 0, stderr
    assert not artifact.exists()


def test_paired_runs_preserve_images_and_validate_output(experiment):
    work, plan, paths = experiment
    output = work / "runs"
    run = invoke("run", plan, "--paths", paths, "--output", output)
    assert run.returncode == 0, run.stderr
    summary = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert summary.returncode == 0, summary.stderr
    result = json.loads(summary.stdout)
    assert result["processes"] == 4
    # Recovery must survive replacing the mutable source executable.
    preserved = (work / "probe").read_bytes()
    (work / "probe").write_text("discarded experimental image\n")
    capsule = output / "images.tar.zst"
    checked = invoke("verify", "--paths", paths, "--archive", capsule)
    assert checked.returncode == 0, checked.stderr
    import tarfile
    with tarfile.open(capsule, "r:zst") as archive:
        members = archive.getmembers()
        assert len(members) == 1
        assert archive.extractfile(members[0]).read() == preserved
    assert result["comparisons"][0]["speed"]["pairs"] == [2, 2]
    assert result["comparisons"][0]["cpu"]["pairs"] == [1, 1]
    reverse = invoke("summarize", plan, "--paths", paths, "--runs", output,
                     "--baseline", "candidate", "--candidate", "control")
    assert reverse.returncode == 0, reverse.stderr
    assert json.loads(reverse.stdout)["comparisons"][0]["speed"]["pairs"] == [0.5, 0.5]
    record_path = output / "0-literal-candidate.json"
    record = json.loads(record_path.read_text())
    assert record["environment"]["WALL"] == "2"
    assert record["image_sha256"] == record["source_sha256"]
    # A clean exit with a wrong answer must invalidate replay as well as execution.
    record["stdout"] = record["stdout"].replace('"result_sum":43', '"result_sum":44')
    record_path.write_text(json.dumps(record))
    bad = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert bad.returncode != 0 and "result_sum" in bad.stderr


def test_measurement_seed_is_explicit_and_replayable(experiment):
    work, plan, paths = experiment
    output = work / "independent-series"
    run = invoke("run", plan, "--paths", paths, "--output", output, "--seed", 41)
    assert run.returncode == 0, run.stderr
    recorded = json.loads((output / "plan.json").read_text())
    assert recorded["recipe"]["measure"]["seed"] == 41
    assert len(recorded["order"]) == 4
    summary = invoke("summarize", plan, "--paths", paths, "--runs", output,
                     "--seed", 41)
    assert summary.returncode == 0, summary.stderr
    result = json.loads(summary.stdout)
    assert result["processes"] == 4
    assert result["comparisons"][0]["speed"]["pairs"] == [2, 2]


def test_block_override_preserves_repetitions_and_replay(experiment):
    work, plan, paths = experiment
    runs = work / "runs"
    result = invoke("run", plan, "--paths", paths, "--output", runs,
                    "--blocks", 3, "--seed", 41)
    assert result.returncode == 0, result.stderr
    assert json.loads((runs / "complete.json").read_text())["processes"] == 6
    assert json.loads((runs / "plan.json").read_text())["recipe"]["measure"]["blocks"] == 3
    summary = invoke("summarize", plan, "--paths", paths, "--runs", runs,
                     "--blocks", 3, "--seed", 41)
    assert summary.returncode == 0, summary.stderr
    assert json.loads(summary.stdout)["comparisons"][0]["speed"]["pairs"] == [2.0, 2.0, 2.0]
    report = invoke("report", plan, "--paths", paths, "--runs", runs,
                    "--output", work / "report", "--blocks", 3, "--seed", 41)
    assert report.returncode == 0 and "2.000 | 3/3" in report.stdout, report.stderr
    mismatch = invoke("report", plan, "--paths", paths, "--runs", runs,
                      "--output", work / "mismatched-report", "--seed", 41)
    assert mismatch.returncode != 0 and "incomplete matrix" in mismatch.stderr
    assert not (work / "mismatched-report").exists()
    invalid = invoke("run", plan, "--paths", paths, "--output", work / "invalid", "--blocks", 0)
    assert invalid.returncode != 0 and "blocks must be positive" in invalid.stderr
    assert not (work / "invalid").exists()


def test_engine_arguments_and_unavailable_memory(experiment):
    work, plan, paths = experiment
    (work / "probe").write_text('''#!/bin/sh
case "$1" in
  "reference engine") engine=reference; held=0 ;;
  "candidate engine") engine=candidate; held=64 ;;
  *) exit 7 ;;
esac
printf '{"engine":"%s","result_sum":43,"long_elapsed_s":%s,"cpu_s":8,"held_bytes":%s}\\n' "$engine" "$WALL" "$held"
''')
    text = plan.read_text().replace('[measure.variants.control]', '''[measure.variants.control]
replace = { "value with spaces" = "reference engine" }
expect = { engine = "reference" }
memory_accounting = "unavailable"''').replace('[measure.variants.candidate]', '''[measure.variants.candidate]
replace = { "value with spaces" = "candidate engine" }
expect = { engine = "candidate" }''')
    plan.write_text(text)
    output = work / "engine-runs"
    run = invoke("run", plan, "--paths", paths, "--output", output)
    assert run.returncode == 0, run.stderr
    for mode, argument in (("control", "reference engine"), ("candidate", "candidate engine")):
        record = json.loads((output / f"0-literal-{mode}.json").read_text())
        assert record["command"][-1] == argument
    summary = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert summary.returncode == 0, summary.stderr
    row = json.loads(summary.stdout)["comparisons"][0]
    assert row["speed"]["pairs"] == [2, 2]
    assert row["held_bytes"] == {"comparable": False, "candidate": [64, 64], "control": None}
    # A different recipe must not silently relabel the recorded invocations.
    plan.write_text(text.replace('"reference engine"', '"other engine"'))
    changed = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert changed.returncode != 0 and "command" in changed.stderr
    plan.write_text(text.replace('WALL = "4"', 'WALL = "9"'))
    changed_env = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert changed_env.returncode != 0 and "environment" in changed_env.stderr
    # Reported counters retain the existing strict equal-capacity check.
    plan.write_text(text.replace('memory_accounting = "unavailable"', 'memory_accounting = "reported"'))
    unequal = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert unequal.returncode != 0 and "retained bytes differ" in unequal.stderr
    plan.write_text(text)
    record_path = output / "0-literal-control.json"
    record = json.loads(record_path.read_text())
    result = json.loads(record["stdout"])
    result["held_bytes"] = 32
    record["stdout"] = json.dumps(result)
    record_path.write_text(json.dumps(record))
    invalid = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert invalid.returncode != 0 and "unavailable" in invalid.stderr


def test_variant_expectations_add_to_common_checks(experiment):
    work, plan, paths = experiment
    text = plan.read_text()
    for name in ("control", "candidate"):
        text = text.replace(f'[measure.variants.{name}]',
                            f'[measure.variants.{name}]\nexpect = {{ result_sum = 44 }}')
    plan.write_text(text)
    for answer in (43, 44):
        probe = work / "probe"
        probe.write_text(probe.read_text().replace('"result_sum":43', f'"result_sum":{answer}'))
        run = invoke("run", plan, "--paths", paths, "--output", work / f"wrong-{answer}")
        assert run.returncode != 0 and "result_sum" in run.stderr


def test_declared_held_capacities_allow_a_measured_layout_change(experiment):
    work, plan, paths = experiment
    (work / "probe").write_text('''#!/bin/sh
test "$1" = "value with spaces" || exit 7
printf '{"result_sum":43,"long_elapsed_s":%s,"cpu_s":8,"held_bytes":%s}\\n' "$WALL" "$HELD"
''')
    text = plan.read_text().replace('WALL = "4"', 'WALL = "4", HELD = "64"')
    text = text.replace('WALL = "2"', 'WALL = "2", HELD = "48"')
    text = text.replace('name = "literal"',
        'name = "literal"\nexpect_held_bytes = { control = 64, candidate = 48 }')
    plan.write_text(text)
    output = work / "different-layouts"
    run = invoke("run", plan, "--paths", paths, "--output", output)
    assert run.returncode == 0, run.stderr
    summary = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert summary.returncode == 0, summary.stderr
    held = json.loads(summary.stdout)["comparisons"][0]["held_bytes"]
    assert held == {"comparable": True, "candidate": [48, 48], "control": [64, 64]}
    record_path = output / "0-literal-candidate.json"
    record = record_path.read_text()
    changed = json.loads(record)
    changed["stdout"] = changed["stdout"].replace('"held_bytes":48', '"held_bytes":49')
    record_path.write_text(json.dumps(changed))
    wrong = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert wrong.returncode != 0 and "held_bytes: expected 48" in wrong.stderr
    record_path.write_text(record)
    plan.write_text(text.replace('control = 64, candidate = 48', 'candidate = 48'))
    incomplete = invoke("summarize", plan, "--paths", paths, "--runs", output)
    assert incomplete.returncode != 0 and "retained bytes differ" in incomplete.stderr
    plan.write_text(text.replace('control = 64', 'typo = 64'))
    unknown = invoke("run", plan, "--paths", paths, "--output", work / "unknown-variant")
    assert unknown.returncode != 0 and "unknown held-memory variants" in unknown.stderr


def test_failure_records_are_kept_and_existing_runs_are_not_replaced(experiment):
    work, plan, paths = experiment
    (work / "probe").write_text("#!/bin/sh\necho decoder-failed >&2\nexit 9\n")
    output = work / "failed"
    bad = invoke("run", plan, "--paths", paths, "--output", output)
    assert bad.returncode != 0
    records = [json.loads(path.read_text()) for path in output.glob("*-literal-*.json")]
    assert len(records) == 1 and records[0]["returncode"] == 9
    assert "decoder-failed" in records[0]["stderr"]
    before = (output / "plan.json").read_bytes()
    again = invoke("run", plan, "--paths", paths, "--output", output)
    assert again.returncode != 0 and (output / "plan.json").read_bytes() == before


def test_build_recipe_replacements_and_expected_failure(experiment):
    work, plan, paths = experiment
    # The recorded command is deliberately wrong until the exact argv replacement.
    recipe = work / "recipe.json"
    recipe.write_text(json.dumps({"command": ["/bin/sh", "-c", "exit 8"]}))
    plan.write_text('''[[build]]
name = "compile"
recipe = "$work/recipe.json"
replace = { "exit 8" = "printf built > artifact" }
cwd = "$work"

[[check]]
name = "negative-control"
argv = ["/bin/sh", "-c", "echo missing-poll >&2; exit 1"]
cwd = "$work"
expect_nonzero = true
stderr_contains = "missing-poll"
''')
    run = invoke("build", plan, "--paths", paths, "--output", work / "build-log")
    assert run.returncode == 0, run.stderr
    assert (work / "artifact").read_text() == "built"
    run = invoke("check", plan, "--paths", paths, "--output", work / "check-log")
    assert run.returncode == 0, run.stderr
    record = json.loads((work / "check-log/negative-control.json").read_text())
    assert record["returncode"] == 1 and "missing-poll" in record["stderr"]


def test_timeout_preserves_partial_output(experiment):
    work, plan, paths = experiment
    plan.write_text('''[[check]]
name = "hung"
argv = ["/bin/sh", "-c", "echo entered; exec sleep 10"]
cwd = "$work"
timeout = 0.05
''')
    bad = invoke("check", plan, "--paths", paths, "--output", work / "timeout")
    assert bad.returncode != 0
    record = json.loads((work / "timeout/hung.json").read_text())
    assert record["error"] == "timeout" and "entered" in record["stdout"]


def test_timeout_stops_the_whole_process_group(experiment):
    work, plan, paths = experiment
    helper = work / "child.py"
    helper.write_text('''import fcntl, os, time
lock = open("lock", "w")
fcntl.flock(lock, fcntl.LOCK_EX)
if os.fork() == 0:
    time.sleep(8)
else:
    print("locked", flush=True)
    os.wait()
''')
    plan.write_text(f'''[[check]]
name = "hung-tree"
argv = ["uv", "run", "--no-project", "--python", "{sys.executable}", "python", "$work/child.py"]
cwd = "$work"
timeout = 0.5
''')
    bad = invoke("check", plan, "--paths", paths, "--output", work / "timeout-tree")
    assert bad.returncode != 0
    record = json.loads((work / "timeout-tree/hung-tree.json").read_text())
    assert record["error"] == "timeout" and "locked" in record["stdout"]
    assert record["finished"] - record["started"] < 3
    import fcntl
    with (work / "lock").open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_timeout_kills_silent_child_after_wrapper_exits(experiment):
    work, plan, paths = experiment
    (work / "child.py").write_text('''import fcntl, os, signal, time
from pathlib import Path
ready, notify = os.pipe()
if os.fork() == 0:
    os.close(ready)
    with open(os.devnull, "w") as output:
        os.dup2(output.fileno(), 1)
        os.dup2(output.fileno(), 2)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    lock = open("child-lock", "w")
    fcntl.flock(lock, fcntl.LOCK_EX)
    os.write(notify, b"1")
    os.close(notify)
    time.sleep(10)
else:
    os.close(notify)
    os.read(ready, 1)
    os.close(ready)
    Path("child-pgid").write_text(str(os.getpgrp()))
    print("locked", flush=True)
    time.sleep(10)
''')
    plan.write_text(f'''[[check]]
name = "silent-child"
argv = ["uv", "run", "--no-project", "--python", "{sys.executable}", "python", "$work/child.py"]
cwd = "$work"
timeout = 0.5
''')
    try:
        bad = invoke("check", plan, "--paths", paths, "--output", work / "timeout-child")
        assert bad.returncode != 0
        record = json.loads((work / "timeout-child/silent-child.json").read_text())
        assert record["error"] == "timeout" and "locked" in record["stdout"]
        with (work / "child-lock").open() as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        if (pgid := work / "child-pgid").exists():
            try:
                os.killpg(int(pgid.read_text()), signal.SIGKILL)
            except ProcessLookupError:
                pass


def test_timeout_drains_ninja_job_process_groups(experiment):
    work, plan, paths = experiment
    (work / "job.py").write_text('''import fcntl, os, time
from pathlib import Path
lock = open("job-lock", "w")
fcntl.flock(lock, fcntl.LOCK_EX)
Path("job-pgid").write_text(str(os.getpgrp()))
time.sleep(10)
''')
    (work / "build.ninja").write_text(f'''rule hold
  command = uv run --no-project --python "{sys.executable}" python job.py
build held: hold
''')
    plan.write_text('''[[check]]
name = "ninja-timeout"
argv = ["ninja", "held"]
cwd = "$work"
timeout = 0.5
''')
    try:
        bad = invoke("check", plan, "--paths", paths, "--output", work / "ninja-timeout")
        assert bad.returncode != 0
        record = json.loads((work / "ninja-timeout/ninja-timeout.json").read_text())
        assert record["error"] == "timeout"
        with (work / "job-lock").open() as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        if (pgid := work / "job-pgid").exists():
            try:
                os.killpg(int(pgid.read_text()), signal.SIGKILL)
            except ProcessLookupError:
                pass


@pytest.mark.parametrize("marker", ["CMakeCache.txt", "build.ninja", "pyvenv.cfg"])
def test_freeze_refuses_generated_trees_before_writing_an_archive(experiment, marker):
    work, _, paths = experiment
    generated = work / "generated"
    generated.mkdir()
    (generated / marker).write_text("generated settings\n")
    (generated / "payload").write_bytes(b"rebuildable output")
    archive = work / "evidence.tar.zst"
    refused = invoke("freeze", "--paths", paths, "--root", work,
                     "--archive", archive, "--include", "generated")
    assert refused.returncode != 0 and "generated tree" in refused.stderr
    assert not archive.exists()
    assert (generated / "payload").read_bytes() == b"rebuildable output"


def test_freeze_recovers_explicit_build_flags_and_required_images(experiment):
    work, _, paths = experiment
    generated = work / "generated"
    generated.mkdir()
    flags = generated / "CMakeCache.txt"
    flags.write_text("CMAKE_CXX_FLAGS:STRING=-O2\n")
    archive = work / "selected.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", work,
                    "--archive", archive, "--include", "generated/CMakeCache.txt",
                    "--include", "probe")
    assert frozen.returncode == 0, frozen.stderr
    recovered = work / "recovered"
    recovered.mkdir()
    restored = invoke("restore", "--paths", paths, "--root", recovered,
                      "--archive", archive, "--include", "generated/CMakeCache.txt",
                      "--include", "probe")
    assert restored.returncode == 0, restored.stderr
    assert (recovered / "generated/CMakeCache.txt").read_text() == "CMAKE_CXX_FLAGS:STRING=-O2\n"
    result = subprocess.run([str(recovered / "probe"), "value with spaces"],
                            env=os.environ | {"WALL": "4"}, text=True,
                            capture_output=True, timeout=10)
    assert result.returncode == 0 and json.loads(result.stdout)["result_sum"] == 43


def test_freeze_recovers_both_hard_linked_files(experiment):
    work, _, paths = experiment
    first, second = work / "first", work / "second"
    first.write_bytes(b"shared dependency image")
    second.hardlink_to(first)
    archive = work / "evidence.tar.zst"
    selected = ["--root", work, "--archive", archive, "--include", "first", "--include", "second"]
    frozen = invoke("freeze", "--paths", paths, *selected)
    assert frozen.returncode == 0, frozen.stderr
    pruned = invoke("prune", "--paths", paths, *selected)
    assert pruned.returncode == 0, pruned.stderr
    restored = invoke("restore", "--paths", paths, *selected)
    assert restored.returncode == 0, restored.stderr
    assert first.read_bytes() == second.read_bytes() == b"shared dependency image"


def test_freeze_verifies_recovery_before_pruning(experiment):
    tmp_path, _, paths = experiment
    artifact = tmp_path / "query_probe"
    artifact.write_bytes(b"qualified image")
    source = tmp_path / "a-source.cc"
    source.write_text("source to keep")
    archive = tmp_path / "evidence.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", tmp_path, "--archive", archive,
                    "--include", "a-source.cc", "--include", "query_probe")
    assert frozen.returncode == 0, frozen.stderr
    # Never delete a replacement image merely because an older image was frozen.
    artifact.write_bytes(b"new image")
    refused = invoke("prune", "--paths", paths, "--root", tmp_path, "--archive", archive,
                     "--include", "a-source.cc", "--include", "query_probe")
    assert refused.returncode != 0 and artifact.read_bytes() == b"new image"
    assert source.read_text() == "source to keep"
    artifact.write_bytes(b"qualified image")
    pruned = invoke("prune", "--paths", paths, "--root", tmp_path, "--archive", archive,
                    "--include", "query_probe")
    assert pruned.returncode == 0, pruned.stderr
    verified = invoke("verify", "--paths", paths, "--archive", archive)
    assert verified.returncode == 0, verified.stderr
    assert json.loads(verified.stdout)["members"] == 2


@pytest.mark.parametrize("selection", [("query_probe", ".experiment.lock"), (".",)])
def test_pruning_preserves_the_active_workspace_lock(experiment, selection):
    work, _, paths = experiment
    artifact = work / "query_probe"
    artifact.write_bytes(b"qualified image")
    archive = work.parent / f"{work.name}.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", work,
                    "--archive", archive, "--include", ".")
    assert frozen.returncode == 0, frozen.stderr
    lock = work / ".experiment.lock"
    inode = lock.stat().st_ino
    includes = [arg for name in selection for arg in ("--include", name)]
    refused = invoke("prune", "--paths", paths, "--root", work,
                     "--archive", archive, *includes)
    assert refused.returncode != 0
    assert "active workspace lock" in refused.stderr
    assert artifact.read_bytes() == b"qualified image"
    assert lock.stat().st_ino == inode


def test_pruning_preserves_the_lock_through_a_directory_alias(experiment):
    work, _, paths = experiment
    coordination = work / "coordination"
    coordination.mkdir()
    (work / "alias").symlink_to(coordination, target_is_directory=True)
    paths.write_text(paths.read_text().replace(
        f'build_directory = "{work}"', f'build_directory = "{coordination}"'))
    artifact = work / "query_probe"
    artifact.write_bytes(b"qualified image")
    archive = work / "evidence.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", work,
                    "--archive", archive, "--include", "query_probe",
                    "--include", "alias/.experiment.lock")
    assert frozen.returncode == 0, frozen.stderr
    lock = coordination / ".experiment.lock"
    inode = lock.stat().st_ino
    refused = invoke("prune", "--paths", paths, "--root", work,
                     "--archive", archive, "--include", "query_probe",
                     "--include", "alias/.experiment.lock")
    assert refused.returncode != 0 and "active workspace lock" in refused.stderr
    assert artifact.read_bytes() == b"qualified image"
    assert lock.stat().st_ino == inode


def test_corrupt_archive_blocks_pruning(experiment):
    tmp_path, _, paths = experiment
    artifact = tmp_path / "query_probe"
    artifact.write_bytes(b"keep me")
    archive = tmp_path / "evidence.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", tmp_path, "--archive", archive,
                    "--include", "query_probe")
    assert frozen.returncode == 0, frozen.stderr
    archive.write_bytes(b"not an archive")
    refused = invoke("prune", "--paths", paths, "--root", tmp_path, "--archive", archive,
                     "--include", "query_probe")
    assert refused.returncode != 0 and artifact.read_bytes() == b"keep me"


def test_restore_recovers_only_selected_executable(experiment):
    work, _, paths = experiment
    (work / "images").mkdir()
    artifact = work / "images/probe"
    artifact.write_text("#!/bin/sh\nprintf qualified")
    artifact.chmod(0o755)
    (work / "source.cc").write_text("source to keep")
    archive = work / "evidence.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", work, "--archive", archive,
                    "--include", "images", "--include", "source.cc")
    assert frozen.returncode == 0, frozen.stderr
    recovered = work / "recovered"
    restored = invoke("restore", "--paths", paths, "--root", recovered,
                      "--archive", archive, "--include", "images")
    assert restored.returncode == 0, restored.stderr
    result = subprocess.run([recovered / "images/probe"], capture_output=True, text=True)
    assert result.returncode == 0 and result.stdout == "qualified"
    assert not (recovered / "source.cc").exists()
    assert json.loads(restored.stdout)["files"] == 1


def test_restore_checks_every_target_before_replacing_any(experiment):
    work, _, paths = experiment
    (work / "a-source.cc").write_text("source to keep")
    artifact = work / "probe"
    artifact.write_bytes(b"qualified image")
    archive = work / "evidence.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", work, "--archive", archive,
                    "--include", "a-source.cc", "--include", "probe")
    assert frozen.returncode == 0, frozen.stderr
    recovered = work / "recovered"
    recovered.mkdir()
    (recovered / "probe").write_bytes(b"new image")
    arguments = ("restore", "--paths", paths, "--root", recovered, "--archive", archive,
                 "--include", "a-source.cc", "--include", "probe")
    refused = invoke(*arguments)
    assert refused.returncode != 0 and "different bytes" in refused.stderr
    assert not (recovered / "a-source.cc").exists()
    assert (recovered / "probe").read_bytes() == b"new image"
    replaced = invoke(*arguments, "--replace")
    assert replaced.returncode == 0, replaced.stderr
    assert (recovered / "probe").read_bytes() == b"qualified image"
    assert (recovered / "a-source.cc").read_text() == "source to keep"
    (recovered / "probe").write_bytes(b"another image")
    archive.write_bytes(b"not an archive")
    corrupt = invoke(*arguments, "--replace")
    assert corrupt.returncode != 0 and (recovered / "probe").read_bytes() == b"another image"


def test_restore_preserves_workspace_lock_and_root(experiment):
    work, _, paths = experiment
    (work / "images").mkdir()
    (work / "images/probe").write_bytes(b"qualified image")
    archive = work / "evidence.tar.zst"
    frozen = invoke("freeze", "--paths", paths, "--root", work, "--archive", archive,
                    "--include", "images", "--include", ".experiment.lock")
    assert frozen.returncode == 0, frozen.stderr
    lock = work / ".experiment.lock"
    inode = lock.stat().st_ino
    refused = invoke("restore", "--paths", paths, "--root", work, "--archive", archive,
                     "--include", ".", "--replace")
    assert refused.returncode != 0 and "active workspace lock" in refused.stderr
    assert lock.stat().st_ino == inode
    recovered = work / "recovered"
    recovered.mkdir()
    outside = work / "outside"
    outside.mkdir()
    (recovered / "images").symlink_to(outside, target_is_directory=True)
    escaped = invoke("restore", "--paths", paths, "--root", recovered, "--archive", archive,
                     "--include", "images", "--replace")
    assert escaped.returncode != 0 and "inside" in escaped.stderr
    assert not (outside / "probe").exists()
