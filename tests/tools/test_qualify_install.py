"""Exercise the qualifier's source extraction with a real incremental wheel build."""
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tomllib

import pytest


@pytest.mark.parametrize("option,diagnostic", [
    ("--native-build-dir", "build directories must be inside workspace-build-directory"),
    ("--wheel-build-dir", "build directories must be inside workspace-build-directory"),
    ("--arrow-prefix", "Arrow reference SDK is missing ArrowConfig.cmake"),
    ("--python", "Python interpreter is not executable"),
])
def test_qualification_rejects_invalid_external_paths_before_building(tmp_path, option, diagnostic):
    root = Path(__file__).resolve().parents[2]
    command = ["uv", "run", "--no-project", "--python", sys.executable, "python",
               root / "scripts/qualify_install.py", option, tmp_path / "missing",
               "--work-dir", tmp_path / "output"]
    result = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True, timeout=30)
    assert result.returncode == 2, result.stdout + result.stderr
    assert diagnostic in result.stderr
    assert not (tmp_path / "output").exists()


def test_every_exported_requirement_has_a_hash(monkeypatch):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / 'scripts'))
    import qualify_install
    exported = subprocess.run(qualify_install.EXPORT_REQUIREMENTS, cwd=root, capture_output=True, text=True, check=True).stdout
    # Its hashes follow on the next lines.
    requirements = [line for line in exported.splitlines() if line and line[0] not in ' #']
    assert 'pyarrow' in exported and [line for line in requirements if not line.endswith('\\')] == []


def test_record_of_native_tests_names_each_program_and_library(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / 'scripts'))
    spec = importlib.util.spec_from_file_location('qualify_install', root / 'scripts/qualify_install.py')
    qualifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(qualifier)
    source, build = tmp_path / 'source', tmp_path / 'build'
    source.mkdir()
    (source / 'CMakeLists.txt').write_text('''
cmake_minimum_required(VERSION 3.28)
project(record NONE)
enable_testing()
foreach(name first tests/consumer/second)
  file(CONFIGURE OUTPUT "${CMAKE_BINARY_DIR}/${name}" CONTENT "program ${name}" @ONLY)
endforeach()
file(WRITE "${CMAKE_BINARY_DIR}/data.txt" "data")
add_test(NAME first COMMAND "${CMAKE_BINARY_DIR}/first" "${CMAKE_BINARY_DIR}/data.txt" "${CMAKE_SOURCE_DIR}/CMakeLists.txt")
add_test(NAME second COMMAND "${CMAKE_BINARY_DIR}/tests/consumer/second")
''')
    subprocess.run(['cmake', '-S', source, '-B', build], check=True)
    library = 'plugin.dylib' if sys.platform == 'darwin' else 'plugin.so'
    (build / library).write_bytes(b'library')
    (build / 'unused').write_bytes(b'no test runs this')
    qualifier.record_native_tests(build, tmp_path / 'native.json')
    record = json.loads((tmp_path / 'native.json').read_text())
    assert [test['name'] for test in record['tests']['tests']] == ['first', 'second']
    content = {'first': b'program first', 'tests/consumer/second': b'program tests/consumer/second', 'data.txt': b'data', library: b'library'}
    assert record['files'] == {name: {'sha256': hashlib.sha256(data).hexdigest(), 'size': len(data)} for name, data in content.items()}
    assert sorted(path.name for path in tmp_path.iterdir()) == ['build', 'native.json', 'source']


def test_sdk_inventory_records_installed_library_and_header_before_relocation(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / 'scripts'))
    import qualify_install
    source = tmp_path / 'source'
    source.mkdir()
    (source / 'sdk.cc').write_text('int sdk_value() { return 7; }\n')
    (source / 'sdk.h').write_bytes(b'int sdk_value();\n')
    (source / 'CMakeLists.txt').write_text('''
cmake_minimum_required(VERSION 3.28)
project(inventory LANGUAGES CXX)
add_library(sdk STATIC sdk.cc)
install(TARGETS sdk ARCHIVE DESTINATION lib COMPONENT Development)
install(FILES sdk.h DESTINATION include COMPONENT Development)
''')
    build, prefix = tmp_path / 'build', tmp_path / 'installed'
    ccache = shutil.which('ccache')
    subprocess.run(['cmake', '-S', source, '-B', build, '-G', 'Ninja',
                    f'-DCMAKE_CXX_COMPILER_LAUNCHER={ccache};max_size={qualify_install.CCACHE_MAX_SIZE};compiler_check=content'],
                   check=True)
    subprocess.run(['cmake', '--build', build], check=True)
    subprocess.run(['cmake', '--install', build, '--prefix', prefix,
                    '--component', 'Development'], check=True)
    receipt = tmp_path / 'installed.json'
    qualify_install.write_sdk_inventory(prefix, receipt)
    prefix.rename(tmp_path / 'relocated')
    record = json.loads(receipt.read_text())
    assert record == {'files': {
        'include/sdk.h': hashlib.sha256(b'int sdk_value();\n').hexdigest(),
        'lib/libsdk.a': hashlib.sha256((tmp_path / 'relocated/lib/libsdk.a').read_bytes()).hexdigest(),
    }}
    (tmp_path / 'relocated/include/sdk.h').write_bytes(b'changed header')
    assert json.loads(receipt.read_text()) == record


def test_extra_python_checks_run_without_changing_source(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / 'scripts'))
    spec = importlib.util.spec_from_file_location('qualify_install', root / 'scripts/qualify_install.py')
    qualifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(qualifier)
    source = tmp_path / 'source'
    source.mkdir()
    results = tmp_path / 'results'
    results.mkdir()
    (source / 'test_core.py').write_text(
        f'def test_core():\n    from pathlib import Path\n'
        f'    Path({str(results / "core")!r}).write_text("passed")\n')
    extra = tmp_path / 'test_experiment.py'
    extra.write_text(
        f'def test_experiment():\n    from pathlib import Path\n'
        f'    Path({str(results / "experiment")!r}).write_text("passed")\n')
    destination = tmp_path / 'checks'
    qualifier.stage_python_tests(source, destination, [extra])
    subprocess.run(qualifier.python_command(sys.executable, '-I', '-m', 'pytest',
                                          destination, '-q'), check=True, cwd=tmp_path)
    assert (results / 'core').read_text() == 'passed'
    assert (results / 'experiment').read_text() == 'passed'
    assert sorted(path.name for path in source.iterdir()) == ['test_core.py']
    collision = tmp_path / 'test_core.py'
    collision.write_text('raise RuntimeError("must not replace the core test")\n')
    with pytest.raises(FileExistsError):
        qualifier.stage_python_tests(source, tmp_path / 'collision', [collision])


def test_reused_wheel_build_installs_changed_native_source(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / 'scripts'))
    spec = importlib.util.spec_from_file_location('qualify_install', root / 'scripts/qualify_install.py')
    qualifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(qualifier)
    project = tmp_path / 'project'
    project.mkdir()
    (project / 'pyproject.toml').write_text('''
[build-system]
requires = ["scikit-build-core==1.1.1"]
build-backend = "scikit_build_core.build"
[project]
name = "quixote-rebuild-probe"
version = "0.0.0"
[tool.scikit-build]
wheel.packages = []
sdist.inclusion-mode = "explicit"
sdist.include = ["/pyproject.toml", "/CMakeLists.txt", "/probe.cc"]
''')
    (project / 'CMakeLists.txt').write_text('''
cmake_minimum_required(VERSION 3.28)
project(rebuild_probe LANGUAGES CXX)
find_package(Python COMPONENTS Interpreter Development.Module REQUIRED)
Python_add_library(_rebuild_probe MODULE WITH_SOABI probe.cc)
install(TARGETS _rebuild_probe LIBRARY DESTINATION .)
''')
    ccache = shutil.which('ccache')
    assert ccache, 'Native tooling regression requires the configured ccache'
    environment = os.environ.copy()
    # Keep the installed build tools and their shared caches; isolate artifacts.
    environment['CMAKE_BUILD_PARALLEL_LEVEL'] = '2'
    build = tmp_path / 'wheel-build'
    extracted = tmp_path / 'source-archive'
    installed = tmp_path / 'installed'
    subprocess.run(['uv', 'venv', installed, '--python', sys.executable],
                   check=True, env=environment)
    for value in (7, 42):
        (project / 'probe.cc').write_text('''
#include <Python.h>
static PyObject* value(PyObject*, PyObject*) { return PyLong_FromLong(VALUE); }
static PyMethodDef methods[] = {{"value", value, METH_NOARGS, nullptr}, {nullptr}};
static PyModuleDef module = {PyModuleDef_HEAD_INIT, "_rebuild_probe", nullptr, -1, methods};
PyMODINIT_FUNC PyInit__rebuild_probe() { return PyModule_Create(&module); }
'''.replace('VALUE', str(value)))
        dist = tmp_path / f'dist-{value}'
        subprocess.run(['uv', 'build', project, '--sdist', '--no-build-isolation',
                        '--python', sys.executable, '--out-dir', dist],
                       check=True, env=environment)
        if extracted.exists():
            shutil.rmtree(extracted)
        source = qualifier.extract_source(next(dist.glob('*.tar.gz')), extracted)
        subprocess.run(['uv', 'build', source, '--wheel', '--no-build-isolation',
                        '--python', sys.executable, '--out-dir', dist,
                        '-C', f'build-dir={build}', '-C', 'cmake.define.CMAKE_CXX_SCAN_FOR_MODULES=OFF',
                        '-C', f'cmake.define.CMAKE_CXX_COMPILER_LAUNCHER={ccache};max_size=8GiB;compiler_check=content'],
                       check=True, env=environment, cwd=source)
        subprocess.run(['uv', 'pip', 'install', '--python', installed / 'bin/python',
                        '--no-deps', '--reinstall', next(dist.glob('*.whl'))],
                       check=True, env=environment)
        result = subprocess.check_output(
            qualifier.python_command(installed / 'bin/python', '-I', '-c',
                                     'import _rebuild_probe; print(_rebuild_probe.value())'),
            text=True, env=environment, cwd=tmp_path)
        assert int(result) == value


def test_staged_nanobind_avoids_rebuilds_and_ccache_misses_across_venvs(tmp_path):
    """Ephemeral build/test venvs must share staged nanobind paths for Ninja and ccache."""
    root = Path(__file__).resolve().parents[2]
    ccache = shutil.which('ccache')
    assert ccache, 'Native tooling regression requires the configured ccache'
    nanobind_pkg = Path(subprocess.check_output(
        [sys.executable, '-c', 'import nanobind, pathlib; print(pathlib.Path(nanobind.__file__).parent)'],
        text=True).strip())
    venvs = []
    for name in ('build1', 'test1', 'build2'):
        venv = tmp_path / name
        subprocess.run(['uv', 'venv', str(venv), '--python', sys.executable], check=True)
        site_packages = next(venv.glob('lib/python*/site-packages')) if sys.platform != 'win32' else venv / 'Lib/site-packages'
        shutil.copytree(nanobind_pkg, site_packages / 'nanobind')
        venvs.append(venv / ('Scripts/python.exe' if sys.platform == 'win32' else 'bin/python'))
    ccache_dir = tmp_path / 'ccache'
    ccache_dir.mkdir()
    build = tmp_path / 'wheel-build'
    env = os.environ.copy()
    env.update({
        'CCACHE_DIR': str(ccache_dir),
        'CCACHE_MAXSIZE': '2GiB',
        'CCACHE_COMPILERCHECK': 'content',
        'CCACHE_BASEDIR': str(tmp_path),
        'CMAKE_C_COMPILER_LAUNCHER': Path(ccache).as_posix(),
        'CMAKE_CXX_COMPILER_LAUNCHER': Path(ccache).as_posix(),
        'CMAKE_BUILD_PARALLEL_LEVEL': '4',
    })
    common = ['-S', str(root), '-B', str(build), '-G', 'Ninja',
              '-DCMAKE_BUILD_TYPE=Release', '-DQUIXOTE_BUILD_PYTHON=ON',
              '-DQUIXOTE_BUILD_PARQUET=OFF', '-DQUIXOTE_BUILD_ADBC=OFF']
    if sys.platform == 'win32':
        common += ['-DCMAKE_C_COMPILER=clang-cl', '-DCMAKE_CXX_COMPILER=clang-cl', '-DCMAKE_LINKER_TYPE=LLD']

    subprocess.run(['cmake', '--fresh', *common, '-DBUILD_TESTING=OFF',
                    f'-DPython_EXECUTABLE={venvs[0].as_posix()}'], check=True, env=env)
    ninja_build1 = (build / 'build.ninja').read_text()
    assert 'build1' not in ninja_build1
    assert '_nanobind/include' in ninja_build1
    first = subprocess.run(['cmake', '--build', str(build), '--target', 'nanobind-static', '-j4'],
                           check=True, env=env, text=True, capture_output=True)
    assert 'Building CXX object' in first.stdout

    # Reconfiguring for tests/wheel/run.py with another venv must keep nanobind-static up to date
    # and keep ephemeral venv paths out of _native, _quixote_test, and nanobind-static build rules.
    subprocess.run(['cmake', *common, '-DBUILD_TESTING=ON',
                    f'-DPython_EXECUTABLE={venvs[1].as_posix()}'], check=True, env=env)
    ninja_test1 = (build / 'build.ninja').read_text()
    assert 'build1' not in ninja_test1 and 'test1' not in ninja_test1
    retest = subprocess.run(['cmake', '--build', str(build), '--target', 'nanobind-static', '-j4'],
                            check=True, env=env, text=True, capture_output=True)
    assert 'Building CXX object' not in retest.stdout, retest.stdout

    # A fresh build from a third ephemeral venv must hit ccache on every nanobind-static file.
    subprocess.run([ccache, '--zero-stats'], check=True, env=env)
    subprocess.run(['cmake', '--fresh', *common, '-DBUILD_TESTING=OFF',
                    f'-DPython_EXECUTABLE={venvs[2].as_posix()}'], check=True, env=env)
    assert 'build2' not in (build / 'build.ninja').read_text()
    subprocess.run(['cmake', '--build', str(build), '--target', 'nanobind-static', '-j4'],
                   check=True, env=env)
    stats = dict(
        line.split('\t', 1)
        for line in subprocess.check_output([ccache, '--print-stats'], text=True, env=env).splitlines()
        if '\t' in line
    )
    assert int(stats['direct_cache_hit']) >= 11, stats
    assert int(stats['cache_miss']) == 0, stats

    # Changing the staged version file simulates an upgraded nanobind in a reused build tree:
    # stale files in _nanobind must be removed and the stage refreshed cleanly.
    stale_marker = build / '_nanobind/include/stale_header.h'
    stale_marker.write_text('// stale\n')
    version_file = build / '_nanobind/cmake/nanobind-config-version.cmake'
    version_file.write_text(version_file.read_text() + '\n# simulated old version\n')
    subprocess.run(['cmake', *common, '-DBUILD_TESTING=OFF',
                    f'-DPython_EXECUTABLE={venvs[2].as_posix()}'], check=True, env=env)
    assert not stale_marker.exists()
    assert version_file.read_bytes() == (nanobind_pkg / 'cmake/nanobind-config-version.cmake').read_bytes()
