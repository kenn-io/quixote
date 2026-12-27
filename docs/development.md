---
type: Guide
title: "Development"
description: "Set up development builds, dependencies and benchmarks."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T14:08:08Z" }
---

# Development

Research builds and benchmarks use the [experiment runner](experiments.md),
with readable recipes and explicit local host paths.

The initial local baseline uses GCC 15.2/libstdc++, CMake 4.2.3, Ninja 1.13.2,
uv 0.13.0 and regular CPython 3.14.4 on Linux. Use uv for all Python commands. `.venv` is the environment created by uv.
Installations stay in this checkout;
the host compiler and libc are not a hermetic release SDK.

Apple builds target macOS 15.0 (Sequoia) or newer. Standalone CMake
defaults to that deployment target and rejects lower targets from either the
cache or environment. The Mac packaging override sets the same CMake target
and wheel tag without requiring the release wrapper.

The wheel workflow selects Xcode 26.3 explicitly for SDK and wheel qualification.
The macOS 15 runner's default Xcode 16.4 lacks `std::jthread`, which the native
tests use. The compiler version and macOS deployment target are separate settings.

CMake uses ccache when it is on `PATH` or installed as `prefix/ccache/ccache`.
The launcher caps the shared host cache at 8 GiB and hashes compiler contents.
Use the same launcher for research configurations; do not create a cache per
experiment. Check actual hits with `prefix/ccache/ccache --show-stats` after a
rebuild. Optimization flags and debug paths are unchanged. C++ module scanning
is disabled by default: the project has no modules, and GCC's scan flags bypass
the cache. The standalone consumer fixture sets this explicitly because it
does not inherit development settings from the installed SDK.

For a local Linux x86-64 installation of the qualified ccache 4.14.2 binary:

```sh
mkdir -p prefix/ccache
curl -fL https://github.com/ccache/ccache/releases/download/v4.14.2/ccache-4.14.2-linux-x86_64-glibc.tar.xz -o prefix/ccache/ccache.tar.xz
printf '%s  %s\n' bd1313f5316f594443dcb4113a4191c666ac6450e0cf016ff8cb8b080f46c160 prefix/ccache/ccache.tar.xz | sha256sum --check
tar -xJf prefix/ccache/ccache.tar.xz -C prefix/ccache --strip-components=1
export PATH="$PWD/prefix/ccache:$PATH"
```

On macOS use the upstream Darwin universal binary in the same local layout.
The compiler cache is a development tool, not a library or wheel dependency.

Linux development presets use mold with GCC/Clang. Install the pinned upstream
[mold 3.0.0 binary](https://github.com/rui314/mold/releases/tag/v3.0.0) locally:

```sh
mkdir -p prefix/mold
curl -fL https://github.com/rui314/mold/releases/download/v3.0.0/mold-3.0.0-x86_64-linux.tar.gz -o prefix/mold-3.0.0-x86_64-linux.tar.gz
printf '%s  %s\n' 6c90d4a474c7c0409dfb575be03a5345878ac14fdba18de8b40fa58c60121189 prefix/mold-3.0.0-x86_64-linux.tar.gz | sha256sum --check
tar -xzf prefix/mold-3.0.0-x86_64-linux.tar.gz -C prefix/mold --strip-components=1
```

CMake finds `ld.mold` on `PATH` or in `prefix/mold/bin` and passes its directory
to the compiler driver at link time. Verify the actual linker with
`readelf -p .comment build/dev/error_test`. An explicit `CMAKE_LINKER_TYPE`
overrides this development default. macOS keeps its native linker, and normal
library/package builds keep the consumer's toolchain. Research configurations
must select mold explicitly and record the link flags; preserve qualified
control images before relinking. A linker change does not establish query speed.

On Linux the `dev` preset links programs without debug sections, or the test
programs together take 13 GB. For a debugger configure with
`-DQUIXOTE_LINK_DEBUG_INFO=ON`; only the programs link again.

```sh
uv python install --install-dir prefix/python --no-bin 3.14.4
UV_PYTHON_INSTALL_DIR="$PWD/prefix/python" uv sync --managed-python --locked --no-install-project --group dev --group interop
uv run --no-sync python scripts/workspace.py check
cmake --preset dev
cmake --build --preset dev
ctest --preset dev --output-on-failure
uv pip install --no-build-isolation --no-deps -e .
QUIXOTE_TEST_PARQUET=1 uv run --no-sync pytest -n 4 --dist loadfile --max-worker-restart 0
```

`-n 4` runs the tests in four processes, and `--dist loadfile` keeps those of a file in one
of them. Without `--max-worker-restart 0`, a file that crashes is started again up to 16
times. Leave all three out to stop in a debugger.

The `check` stops you before a build that the disk has no room for. See
[workspace upkeep](#workspace-upkeep) for the limits and how to make room.

Test what a SQL statement answers in [tests/sql](../tests/sql/README.md), which needs neither
Python nor C++. `build/dev/sqltest FILE` runs one file, and `FILE:LINE` one query.

In a native program with several tests, call each as `RUN(Test())` from
`tests/support/run_test.h`. It writes the name first, so the output of a program that crashes or
runs out of time ends with the test that did.

After a change to how the SQL planner looks up names, also run
`uv run --no-sync python scripts/compare_name_lookup.py`. It compares about 260,000
statements with DuckDB in one or two minutes, and fails if Quixote gives an answer that
DuckDB does not give. The normal tests run one in a hundred of them.

The lock includes build dependencies and optional Arrow/Polars test consumers.
The package itself has no Python runtime dependencies. Native configuration uses
the venv's Python and installed nanobind; it never downloads dependencies.

The `dev` preset builds PIC static `Quixote::core`, `Quixote::thread_pool`,
`Quixote::interchange` and the Python extension.
Standalone CMake defaults to Python disabled. Only implemented components have
targets. The shared-library consumer tests throw and catch the public engine
exception under hidden default visibility, both through a linked library and
through a separately loaded library containing its own static engine copy.
Linux native sanitizers use the full standalone qualification recipe. It
requires Parquet enabled and the optional Arrow/TBB/reference tests disabled;
registry validation rejects missing or unexpected tests. Run one executable at a
time rather than linking the entire sanitizer suite:

```sh
uv run --no-sync python scripts/workspace.py check
cmake --preset asan -DQUIXOTE_BUILD_PARQUET=ON -DQUIXOTE_CONSUMER_PARQUET=ON \
  -DQUIXOTE_BUILD_TBB=OFF -DQUIXOTE_BUILD_ARROW_ADAPTER=OFF \
  -DQUIXOTE_TEST_ARROW_REFERENCE=OFF
mkdir -p build/qualification
cat > build/qualification/linux-sanitize-paths.toml <<EOF
[paths]
repo = "$PWD"
source = "$PWD"
build_directory = "$PWD/build"
work = "$PWD/build/qualification"
native_build = "$PWD/build/asan-gcc"
cmake = "$(command -v cmake)"
ctest = "$(command -v ctest)"
[environment]
ASAN_OPTIONS = "halt_on_error=1:detect_leaks=1"
UBSAN_OPTIONS = "halt_on_error=1:print_stacktrace=1"
EOF
uv run --no-sync python scripts/experiment.py ctest \
  tests/qualification/standalone.toml \
  --paths build/qualification/linux-sanitize-paths.toml \
  --output build/qualification/linux-sanitize
```

Use a fresh output directory for changed inputs. After a storage interruption,
use the same command with `--resume`; the runner checks completed evidence before
continuing. It reserves 1 GiB of link headroom, retains both typed exception
consumer images and retires other passing test images only after all targets
pass. Preserve source pins, flags and results for release qualification. Native
Apple sanitizers use their qualified toolchain and host-specific environment;
this Linux command does not qualify Apple or its leak detection.

The `cancellation` and `cancellation_parallel` tests check queued admission,
retained output and accepted source I/O with one and four CPU workers. TBB builds
register the corresponding `cancellation_tbb` cases. They reject early drain,
check exact retained values and verify that the session still accepts queries.
On macOS too these diagnostic targets omit linked debug sections, so each
executable does not copy the dependencies' large debug data.

For native cancellation diagnostics, `build/dev/cancellation_test 128 4 2`
emits JSON samples. Arguments are repetitions, CPU workers and the source's
deliberate I/O hold in milliseconds. Request, source-hook, source-release and
drain times are separate. These controlled-source timings do not measure actual
Parquet I/O or busy CPU cancellation. Use native builds and keep compilation,
transfers and profiling idle while measuring.

The current sanitizer preset uses GCC's ASan/UBSan: the installed Clang lacks
compiler-rt. It builds with `-O1 -g1`, because at `-O0` some suites exceed their
CTest time limits. `_GLIBCXX_ASSERTIONS` adds the bounds checks of the C++ library,
for an index past the end of a `std::span` that ASan cannot see when the memory
there is valid. Reports keep file and line numbers. The optimizer can remove a
bad access or an overflow whose result nothing uses. To inspect C++ variables in
a debugger, configure with `-DCMAKE_CXX_FLAGS_DEBUG="-O1 -g"`. The local uv Python includes the headers absent from system Python.

Build a local wheel using the locked environment and installed CMake/Ninja:

```sh
uv build --wheel --no-build-isolation --python .venv/bin/python
uv venv build/wheel-check --python 3.14.4
uv pip install --python build/wheel-check/bin/python --no-deps dist/quixote_engine-*.whl
uv run --no-project --python build/wheel-check/bin/python python -I -c 'import quixote; print(quixote.__version__)'
```

The wheel includes native query execution and Arrow capsule interchange. Run
`examples/in_memory.py` with the optional PyArrow consumer to check actual values.
The development build additionally provides `_quixote_test` for real PMR failure
and Python producer tests; it is not installed in the wheel. The wheel tag
describes the local OS/CPython ABI. These builds do not establish manylinux,
abi3, universal macOS binaries or support for older macOS releases.

Install native artifacts into a local prefix and use `find_package(Quixote
CONFIG REQUIRED)` with `Quixote::core` or `Quixote::interchange`. The package
exports public headers and static archives; its exceptions carry visible type information so catches
work across shared libraries built with the same toolchain.

```sh
cmake --install build/dev --prefix prefix/sdk --component Development
cmake -S tests/consumer -B build/consumer -G Ninja -DCMAKE_PREFIX_PATH="$PWD/prefix/sdk"
cmake --build build/consumer
ctest --test-dir build/consumer --output-on-failure
```

Changing a pinned dependency requires regenerating `uv.lock`, then rerunning
the relevant native/package checks. Preserve raw qualification logs under
`build/logs/` for C interoperability qualification.

The Python binding sanitizer check uses a separate `build/asan-python` configured
like the native sanitizer build with Python enabled. Install its Python component
into `prefix/sdk-asan`, and copy the package `__init__.py` beside the extension.
Run Python with `-S` and explicit package paths to avoid the editable import hook
selecting the unsanitized installed extension. Preload both GCC's `libasan.so`
and `libstdc++.so`; preloading ASan alone fails its `__cxa_throw` interceptor in
this Python executable. Set `QUIXOTE_TEST_EXTENSION_DIR` to that sanitizer build.
Interpreter leak detection is disabled for this mixed third-party process;
ASan/UBSan checks remain enabled on the engine, bindings and test extension.
Native CTest continues to use the ordinary sanitizer preset.

## Windows

Windows builds use clang-cl with the MSVC runtime, because MSVC has no 128-bit
integer type. Install the Visual Studio 2022 Build Tools (C++ workload and
Windows SDK), then keep LLVM 23.1.6, ccache 4.14.2, CMake and Ninja in
`prefix/`. From PowerShell in the checkout, on x86-64:

```powershell
New-Item -ItemType Directory -Force prefix\llvm, prefix\ccache | Out-Null
curl.exe -fL -o prefix\llvm.tar.xz https://github.com/llvm/llvm-project/releases/download/llvmorg-23.1.6/clang+llvm-23.1.6-x86_64-pc-windows-msvc.tar.xz
(Get-FileHash -Algorithm SHA256 prefix\llvm.tar.xz).Hash  # 16AF05919CF36958DFB4DDAA4FC4D9D4FF577F5DAEB76BC112EA49CD8CED82B2
tar -xf prefix\llvm.tar.xz -C prefix\llvm --strip-components=1
curl.exe -fL -o prefix\ccache\ccache.zip https://github.com/ccache/ccache/releases/download/v4.14.2/ccache-4.14.2-windows-x86_64.zip
(Get-FileHash -Algorithm SHA256 prefix\ccache\ccache.zip).Hash  # 6993CE645E53192CEC592EE23186200B574AC4C59097ECDE8D9CFD681B47AE84
tar -xf prefix\ccache\ccache.zip -C prefix\ccache --strip-components=1
uv venv prefix\tools
uv pip install --python prefix\tools cmake==4.4.5 ninja==1.13.2
$env:PATH = "$PWD\prefix\llvm\bin;$PWD\prefix\ccache;$PWD\prefix\tools\Scripts;$env:PATH"
$env:UV_PYTHON_INSTALL_DIR = "$PWD\prefix\python"
uv python install --no-bin 3.14.4
uv sync --managed-python --locked --no-install-project --group dev --group interop
cmake --preset windows
cmake --build --preset windows
ctest --preset windows
uv pip install --no-build-isolation --no-deps -e .
$env:QUIXOTE_TEST_PARQUET = "1"; $env:QUIXOTE_TEST_EXTENSION_DIR = "$PWD\build\windows"
uv run --no-sync pytest tests/python
```

On ARM64 hosts use the `aarch64-pc-windows-msvc` LLVM archive (SHA-256
`fa5a25df6a1405fdfb9942f4d5cc73bfc3b8b31cfd43ee2fbd43bd2e3168be01`), the
`windows-aarch64` ccache archive
(`47ea5a0ed661bea53962d8fb8ee9a1769092d979a6f7c73d3081499b3305b2ab`) and
`cpython-3.14.4-windows-aarch64-none`; uv otherwise installs the emulated x64
interpreter, which cannot load an ARM64 extension. pyarrow publishes no Windows
ARM64 wheels, so sync without `--group interop` there; the Python tests that use
pyarrow run on x86-64. The `Windows` workflow builds and runs the native, Python
and ADBC validation tests on x86-64.

Platform differences the build handles:

- `cmake/msvc_int128_packing.h` is included first in every C++ source. MSVC's
  headers pack standard-library types to 8 bytes, which would place `__int128`
  members of `std::optional` and similar types where clang's aligned loads fault.
- The wheel and the `windows` preset link the C++ runtime statically
  (`CMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded`). Its DLLs come only with the Visual C++
  Redistributable, and without them `import quixote` fails. The C runtime stays the one of
  Windows. `scripts/windows_wheels.py` refuses a wheel that needs other DLLs.
- Core links compiler-rt's builtins library for 128-bit division and
  conversions; the SDK installs a copy as `quixote_builtins.lib`.
- Test executables reserve an 8 MiB stack, as Linux gives its main thread. With
  the 1 MiB that Windows gives otherwise, SQL reaches its nesting limits sooner.
- Run the ADBC validation suite with `PYTHONUTF8=1`: it reads its query files
  with the locale encoding otherwise.

## Sample native query CPU

Use the `profile` preset to build the Parquet-enabled Python module with
`-O2 -g1 -fno-omit-frame-pointer`. Stage the module beside its Python package.
Run the profiler from the checkout using a uv environment with the dev and
interop groups and no editable install:

```sh
uv run --no-sync python scripts/workspace.py check
cmake --preset profile
cmake --build --preset profile --target _native
mkdir -p build/profile-stage/quixote
cp python/quixote/__init__.py build/profile/_native*.so build/profile-stage/quixote/
PYTHONPATH="$PWD/build/profile-stage" uv run --no-sync python benchmarks/tpch/profile.py \
  --scale 10 --query Q09 --data-dir build/tpch-data/sf10 --threads 8 --io-threads 2 \
  --cpu-profile --out build/q09-cpu
```

Linux needs the gperftools headers, `libprofiler`, binutils, a C compiler and one of
`pprof`, `google-pprof` or `go tool pprof`. For a local installation, set
`QUIXOTE_PROFILER_LIBRARY` to the absolute path of `libprofiler.so` and
add the profiler's bin directory to `PATH`. The runner registers new workers,
sets `CPUPROFILE_PER_THREAD_TIMERS=1` and samples during collection.
Read `pprof_top_self.txt` for samples in each function and
`pprof_top_cum.txt` for samples including callees. Keep the sampled module
at its original path to inspect `cpu.prof` again.

On macOS, install Xcode and select it with `xcode-select`. The runner takes a
separate whole-process Time Profiler recording, including Python startup, and
writes `xctrace_top.txt`. Use a counter-only run for wall-time comparisons.

## Optional Arrow adapter and full installation check

Point the Arrow preset at the application SDK; the preset keeps Python disabled:

```sh
export QUIXOTE_ARROW_PREFIX=/path/to/arrow-sdk
cmake --preset arrow
cmake --build --preset arrow
ctest --preset arrow --output-on-failure
uv run --no-sync python scripts/qualify_install.py --arrow-prefix "$QUIXOTE_ARROW_PREFIX"
```

The qualification command creates a fresh `build/qualify-install-*` directory and
preserves all logs. `--work-dir` selects a directory inside
`--workspace-build-directory`, which defaults to `build`. The latter sets the
shared storage budget when qualifying a source snapshot outside the checkout.
Headroom is checked on the build directory's filesystem, using its nearest
existing parent before the directory is created; `workspace.py status` reports
that same filesystem.
Developer CMake builds use the matching `QUIXOTE_WORKSPACE_BUILD_DIRECTORY` option.
Use `--native-build-dir build/dev` and
`--wheel-build-dir build/wheel/cp314-cp314-linux_x86_64` to reuse the existing
build caches with a fresh qualification output directory; both must remain
inside the budgeted build directory. Qualification uses explicit
`-O2 -g0 -DNDEBUG` native SDK flags and strips debug sections from consumer/module
links. This keeps fresh CMake configurations from restoring large template debug
data; profiling builds retain their separately selected symbols and flags.
Optional components reset between configurations. The harness verifies an archive of native
test executables before the next configuration replaces them. After freezing
completed artifacts, a reused work directory may contain only `sdk-build` and
`wheel-build` caches. `--native-only` reruns native packages and consumers without
rebuilding wheels. It installs and relocates native
packages by moving their generated prefixes, builds standalone consumers, and tests the
adapter component plus a core-only consumer of the same installation. Each native
or wheel build and each run of the whole Python suite may take 1,200 seconds;
`--build-timeout` changes that limit. Other commands have 300 seconds. It builds
an sdist, builds each wheel from that extracted source archive, and
advances extracted input timestamps so a reused build recompiles changed sources.
It installs into fresh uv environments. The bare environment exercises runtime and
validation without PyArrow; the interop environment uses hash-locked dependencies
and runs the copied Python suite outside this source tree with PYTHONPATH cleared.
Fresh processes exercise Quixote/PyArrow/Polars import orders and query teardown.
Use `--extra-python-test PATH` for experiment-specific checks. The harness copies
them into its output beside the normal Python suite and rejects name collisions;
the source snapshot stays unchanged.
The development fixture extension is supplied explicitly for fault/producer tests
and is not part of either wheel. ELF or Mach-O dependencies and artifact hashes
are saved, alongside actual loaded-library checks in Python. The artifact
manifest also hashes every file in the relocated Development prefixes.

Sanitizer coverage of the optional adapter uses a separate local build with the
same ASan/UBSan flags as `asan` and `QUIXOTE_BUILD_ARROW_ADAPTER=ON`. It instruments
Quixote and the adapter; the supplied Arrow SDK is not rebuilt with sanitizers.
Native Apple qualification uses Apple Clang/libc++ and separate artifacts.

## Optional oneTBB executor

On macOS, supply a native TBB SDK; an Arrow SDK is needed only for optional
reference/adapter checks. Zstandard builds from the vendored sources with the
selected compiler. The same installation harness accepts a compatible alternative
`libtbb.12.dylib`. It uses `ctypes.util.dllist()` to check the runtime actually
loaded, and `otool`/`dyld_info` for Mach-O dependencies and imports/exports.
Signed tools can remove inherited `DYLD_*` variables before forwarding them.
For uv commands, put the selected runtime directory in an environment file and
use `uv run --env-file`; the qualification harness does this automatically. It
also runs CTest's listed consumer commands through uv when testing an alternative
runtime, then checks dyld's report to establish that those consumers loaded it.
Only expose the TBB directory, since an Arrow SDK path can override PyArrow's
bundled libraries. All tools, SDKs, Python installations and builds remain local.

The TBB backend is a separate PIC static archive linked to shared oneTBB. Build
against oneTBB 2023.1 or newer; core-only builds do not discover or link it.

```sh
export QUIXOTE_TBB_PREFIX=/path/to/tbb-sdk
cmake --preset tbb
cmake --build --preset tbb
ctest --preset tbb --output-on-failure
```

Installed C++ consumers request `find_package(Quixote CONFIG REQUIRED COMPONENTS
tbb)`, link `Quixote::tbb`, and call `quixote::MakeTbbRuntime` from
`<quixote/tbb.h>`. `Runtime::Make` continues to use the plain pool. Quixote checks
the loaded interface version before creating the arena: it must be at least the
build interface and have the same interface major. Binary hashes are recorded
for reproducibility, not used as a compatibility gate.

Build an optional TBB wheel in a separate directory to keep its CMake options
out of the default wheel's cache:

```sh
uv build --wheel --no-build-isolation --python .venv/bin/python \
  --out-dir build/dist-tbb \
  -C cmake.define.QUIXOTE_BUILD_TBB=ON \
  -C cmake.define.TBB_DIR="$QUIXOTE_TBB_PREFIX/lib/cmake/TBB" \
  -C 'build-dir=build/wheel-tbb/{wheel_tag}'
```

This wheel requires an externally supplied shared TBB runtime; it does not bundle
one. Use `qe.Runtime(cpu_executor="tbb")` to select it. Unknown executor names
raise `ValueError`; selecting TBB in the default wheel raises `NotImplementedError`.
When supplying a loader search path, expose only the required TBB libraries.
Adding an entire Arrow development SDK to `LD_LIBRARY_PATH` can override
PyArrow's bundled `libarrow` with a different build having the same SONAME.

An editable development build that enables TBB has the same runtime requirement.
For local use, pass `-C cmake.define.CMAKE_INSTALL_RPATH=/path/to/tbb-only-runtime`
to `uv pip install --no-build-isolation --no-deps -e .`, alongside its existing
build-directory and component settings. The directory should expose only the
selected TBB runtime. This keeps ordinary `uv run` imports usable without a loader
environment variable. Keep that absolute development path in the local build
configuration; distributable wheels must not contain it.

The full installation harness accepts `--tbb-prefix "$QUIXOTE_TBB_PREFIX"` and
`--tbb-alternative-library /path/to/another/libtbb.so.12`. Both are required for
TBB qualification. It runs the same native/Python behavioral suites, relocates
the static SDK, builds TBB and core-only consumers, checks the loaded library
through process mappings, and reruns Python and native consumers with a different
compatible runtime preloaded. The Python suite includes retained streaming,
SIGINT, source cancellation and Quixote/PyArrow/Polars import orders. The
`QUIXOTE_TEST_CPU_EXECUTOR` environment variable belongs only to that test harness;
application selection is always the explicit API argument.

## Optional Parquet reader and writer

The Parquet component builds two private PIC static codecs from vendored sources:
Zstandard 1.5.7, and the Brotli decoder. No system package, external codec prefix
or download is needed. Their upstream archives and file hashes are in
`third_party/provenance.json`. Apple consumers force-load the hidden Zstandard
archive so a host's earlier dylib cannot satisfy those calls; Linux uses ordinary
static linking.

```sh
cmake --preset dev -DQUIXOTE_BUILD_PARQUET=ON
cmake --build --preset dev
ctest --preset dev --output-on-failure
```

Independent Arrow/Parquet fixture writers and reference readers are opt-in:
configure `-DQUIXOTE_TEST_ARROW_REFERENCE=ON` with `Arrow_DIR` and `Parquet_DIR`
pointing to their existing SDK configurations. The offline corpus and decoder
checks do not require those libraries. The production component and default
wheel do not discover or link an Arrow SDK.

Installed C++ consumers request the `parquet` component and link
`Quixote::parquet`; the exported package carries both private static codec archives,
`libquixote_zstd.a` and `libquixote_brotli.a`, and CMake links them.
Thrift's compact-protocol/memory-transport subset is compiled under a private
namespace. No Thrift, Boost, Zstd or Brotli package installation is required. Core-only
consumers do not load Parquet components; shared TBB remains optional.

Normal `uv build` wheels now include Parquet. PyArrow and Polars are optional
interchange consumers, not execution dependencies. The development-only TBB
configuration still requires an external shared TBB runtime.

Pass `--parquet` to `scripts/qualify_install.py` to qualify the native Parquet SDK
as well as normal Python wheels. No `--arrow-prefix` is required; supplying one
explicitly enables reference, adapter and host-first coexistence checks. The
bare wheel round trip uses `tests/python/standalone_parquet.py` and checks exported
integer values without PyArrow. Interop checks use PyArrow's own libraries rather
than adding those libraries to the engine loader path. The default wheel suite
runs with `QUIXOTE_TEST_PARQUET=1`.

The optional [query benchmark harness](../benchmarks/README.md) compares native
execution with the preserved Acero controls and can record separate CPU profiles
and I/O/CPU traces. It is disabled in normal builds and adds no core dependency.

## Optional Vortex scan and writer

The Vortex component wraps Vortex's Rust C FFI (see
[the design](design/vortex.md)). It builds from a local checkout of one pinned
release with a Rust toolchain kept under `build/deps/`. Nothing is installed in
the home directory, and the default build and wheels do not change.

| Pin | Value |
| --- | --- |
| Release | Vortex 0.93.0 |
| Commit | `c1439e69bf833fc702a60335ed674a1674ca358d` |
| `vortex-ffi/cinclude/vortex.h` SHA-256 | `5fd19522da501bcfb0050670ad22eaa8a839f1c0a2c81806f8b44f4812687f93` |
| `Cargo.lock` SHA-256 | `74698106d76fb47c81d0f5c02b86960aa10b0a7e9b62e34150a19601aadecd42` |
| Rust toolchain (from Vortex's `rust-toolchain.toml`) | 1.99.1 |

Set up the checkout and toolchain once, from the repository root:

```sh
git clone --depth 1 --branch 0.93.0 https://github.com/vortex-data/vortex build/deps/vortex
RUSTUP_HOME=$PWD/build/deps/rustup CARGO_HOME=$PWD/build/deps/cargo \
  rustup toolchain install 1.99.1 --profile minimal --no-self-update
cmake --preset dev -DQUIXOTE_BUILD_VORTEX=ON -DQUIXOTE_VORTEX_SOURCE=$PWD/build/deps/vortex
cmake --build --preset dev
ctest --preset dev -L vortex --no-tests=error --output-on-failure
```

The option stays cached in `build/dev`. Configuration fails if the checkout is
not at the pinned commit, the header hash differs, or Rust 1.99.1 is missing
under `QUIXOTE_VORTEX_RUSTUP_HOME` (default: `rustup` next to the checkout).
CMake calls that toolchain's `cargo` and `rustc` directly, so the rustup proxy
never installs a toolchain elsewhere. Cargo downloads go to
`QUIXOTE_VORTEX_CARGO_HOME` (default: `cargo` next to the checkout). The Rust
build output is `build/dev/vortex-ffi/cargo-target` and counts against the
workspace budget. Supported hosts are Linux x86-64 and macOS arm64.

For the Python package, build the editable install with the same checkout and
run the Vortex tests explicitly:

```sh
uv pip install --no-build-isolation --no-deps -e . \
  -C cmake.define.QUIXOTE_BUILD_VORTEX=ON \
  -C cmake.define.QUIXOTE_VORTEX_SOURCE=$PWD/build/deps/vortex
QUIXOTE_TEST_VORTEX=1 QUIXOTE_TEST_PARQUET=1 uv run --no-sync pytest
```

Without `QUIXOTE_TEST_VORTEX`, the Vortex Python tests are skipped except the
one that checks a build without Vortex. Use `TMPDIR` on a disk with room for
the Rust and C++ link temporaries if `/tmp` is small or quota-limited.

To upgrade Vortex, change the pins in `cmake/Vortex.cmake` and this table
together, then rerun the full `vortex` test label and the checks in
[the design](design/vortex.md#verification).

## Optional Lance scan

The Lance component has two parts (see [the design](design/lance.md)). `src/lance`
is C++ and links nothing of Lance. `rust/quixote_lance` is a small Rust crate that
becomes the shared library `libquixote_lance`. `src/lance/quixote_lance.h` is the
interface between them. The default build and wheels do not change.

`rust/quixote_lance` pins everything: the commit of Lance in `Cargo.toml`, all other
crates in `Cargo.lock`, and Rust 1.98.1 in `rust-toolchain.toml`. Keep the toolchain
under `build/deps/`, as for Vortex:

```sh
export RUSTUP_HOME=$PWD/build/deps/rustup CARGO_HOME=$PWD/build/deps/cargo
rustup toolchain install 1.98.1 --profile minimal --no-self-update
cmake --preset dev -DQUIXOTE_BUILD_LANCE=ON \
  -DQUIXOTE_LANCE_CARGO=$(rustup which --toolchain 1.98.1 cargo)
cmake --build --preset dev
ctest --preset dev -L lance --no-tests=error --output-on-failure
```

The first build compiles about 390 crates, which takes a few minutes and 1.5 GB
under `build/dev/lance-target`. To use a library that is built already, set
`QUIXOTE_LANCE_LIBRARY` to it in place of `QUIXOTE_LANCE_CARGO`.

For the Python package, pass the same options and run the Lance tests explicitly:

```sh
uv pip install --no-build-isolation --no-deps -e . \
  -C cmake.define.QUIXOTE_BUILD_LANCE=ON \
  -C cmake.define.QUIXOTE_LANCE_CARGO=$(rustup which --toolchain 1.98.1 cargo)
QUIXOTE_TEST_LANCE=1 QUIXOTE_TEST_PARQUET=1 uv run --no-sync pytest
```

To upgrade Lance, change the commit in `Cargo.toml` and the version in `src/lib.rs`,
start again from the `Cargo.lock` of that version of Lance, write the
[test tables](../tests/fixtures/lance/README.md) again, and run the `lance` tests. The old
tables must stay readable, so read them with the new library first.

## Wheel candidates

Runtime metadata and CMake accept Python 3.11 and newer. Developer/research tools
still run on Python 3.14; artifact archiving uses its standard-library Zstd module.
Select a different qualification runtime with `scripts/qualify_install.py
--python /path/to/runtime-venv/bin/python`. Keep build tools installed in that
venv and invoke the driver through the normal Python 3.14 uv environment. The
driver preserves the venv path when selecting CMake/build/test interpreters.

The release group pins cibuildwheel 4.4.0. Build candidates from an sdist:

```sh
uv sync --inexact --group release --no-install-project
uv build --sdist --out-dir build/release/sdist
uv run --no-sync python scripts/build_wheels.py \
  --sdist build/release/sdist/quixote_engine-0.5.1.tar.gz \
  --only cp311-manylinux_x86_64 --output-dir build/release/wheels
```

The Linux runner mounts the existing local ccache/mold tools and shared compiler
cache into the digest-pinned manylinux image. The cache stays capped at 8 GiB;
four compilation jobs and baseline x86-64 flags are explicit. The host root is
not mounted. Container cache writes use the host's group and a writable group
mask. Each repaired wheel runs `tests/wheel/run.py` outside the source checkout.
It checks bare Parquet/value/lifetimes before installing locked test consumers,
then runs the runtime suite with PyArrow and Polars: all of it on the oldest
Python, and on the others only `BINDING_TESTS` in `scripts/wheel_manifest.py`.
Add a test file there if its result can depend on the version of Python. All wheels
of a platform hold the same engine, and the manifest refuses them otherwise. The private native
test fixture reuses the wheel's build cache, selecting the test environment's
Ninja after uv removes the isolated build environment. Receipts identify the
installed module and actual Arrow libraries. The loader audit records the
interpreter baseline before importing Quixote; Python itself can load Zstd.
Omit `--only` to run all five Linux cells. The runner does not upload artifacts.

The configuration selects CPython 3.11–3.15 for Linux x86-64 and native macOS
arm64. On a native Apple machine, the same entry point uses uv and the locked
delocate dependency. Supply local interpreters explicitly; no system framework
Python installation is needed. For one runtime:

```sh
UV_PYTHON_INSTALL_DIR="$PWD/prefix/python" uv python install --no-bin 3.11
uv run --no-sync python scripts/build_wheels.py \
  --sdist build/release/sdist/quixote_engine-0.5.1.tar.gz \
  --only cp311-macosx_arm64 --output-dir build/release/wheels \
  --python "$(UV_PYTHON_INSTALL_DIR="$PWD/prefix/python" uv python find --managed-python 3.11)"
```

For the full native matrix, omit `--only` and repeat `--python` with the five
3.11–3.15 interpreter paths. The runner checks versions/architecture before
building, targets macOS 15.0/arm64, repairs with delocate and tests the repaired
wheel in a fresh uv environment. It reuses one cache under
`build/release/native/source/`; the source archive must match those staged files
on subsequent invocations. Output includes JUnit results and explicit CMake/Ninja
flags. Temporary test environments are removed; required wheels and evidence
stay available for freezing.

The supported Apple floor is 15.0. The engine imports libc++ PMR runtime symbols;
libc++ deliberately omits their availability annotations, so a successful link
and delocate pass alone do not prove runtime availability. The runner checks the
toolchain's PMR availability macro at the configured target before building. See
[LLVM's availability definitions](https://github.com/llvm/llvm-project/blob/main/libcxx/include/__configuration/availability.h).

For final candidate identity, qualification and eventual publication, follow
[alpha release preparation](releasing.md). Candidate jobs do not upload packages.

## Workspace upkeep

The [CI workflow](../.github/workflows/ci.yml) runs on every pull request and
every push to `main`: it builds the Linux Parquet preset with `ccache` and
`mold`, runs CTest, audits SIMD emission, runs Python and tool tests, and runs
the ADBC validation suite. The native tests also run on the optional TBB executor,
with the oldest oneTBB that it accepts. The Python module of this job is built
without TBB, like the wheels.

The [sanitizer workflow](../.github/workflows/sanitizers.yml) runs native tests
under GCC's ASan and UBSan through the recipe runner. A pull request that
changes engine code runs `tests/qualification/sanitize-inputs.toml`, the suites
that read outside data. Pushes to `main`, manual runs and pull requests labeled
`run-sanitizers` run `tests/qualification/standalone.toml`, which must list every
registered native test. Add a new test executable to that file, and to the first
one if it reads bytes Quixote did not write. The full recipe runs in two jobs
side by side, each with every second line of the file (`--part 1/2`), and the
check `sanitizers` says whether all jobs passed. The label does nothing on a pull
request that changes no engine code. Start the workflow by hand there.

The [wheel candidate workflow](../.github/workflows/wheels.yml) builds one
sdist, then one repaired and tested wheel for each supported version of Python
on each of Linux, macOS, and Windows (`EXPECTED_CELLS` in
`scripts/wheel_manifest.py`), plus Linux and macOS standalone SDKs. A final job
runs `scripts/wheel_manifest.py` to reject missing/extra cells, wrong source
identities, failed receipts, changed module payloads and inconsistent
metadata/tags/notices. Source, candidate and manifest artifacts are retained for
seven days. There is no PyPI upload step. Both `wheels.yml` and the [Windows
workflow](../.github/workflows/windows.yml) run automatically on pushes to
`main` and manual dispatch; on pull requests they are opt-in via the
`run-wheels` and `run-windows` labels (`run-wheels` enables both).

Disposable GitHub Actions jobs select a 16 GiB build budget, 4 GiB minimum free
space and 2 GiB ccache through `GITHUB_ACTIONS=true`, including inside the Linux
build container. These limits fit the smaller hosted disks. Developer/research
hosts keep the 80/50/8 GiB policy below; do not enable CI mode for local research.

Keep current rules in `AGENTS.md`, contracts in the component documentation,
results in the text of the pull request and open work in GitHub issues. Detailed
run history and frozen evidence belong in the sibling research workspace. Keep
failed and adverse measurements as well as successes.

Build output has an 80 GiB budget. Keep at least 50 GiB free on its filesystem.
Run `uv run --no-sync python scripts/workspace.py status` to inspect usage and
`check` before any build. Development presets check at configuration and before
compilation; the installation harness checks before creating a run directory.
These are preflight limits, not filesystem quotas. A failing check requires
cleanup before another build starts.

Reuse the preset directories and one current experiment workspace. Keep only
the current baseline/candidate binaries unpacked. Source snapshots must exclude
build output, virtual environments and caches. Use uv's package cache and one
shared, bounded ccache instead of copying environments between experiments.

After qualification, freeze exact commands, source revisions, measured binaries,
inputs, failures and manifests in one compressed bundle in the research workspace.
Do not archive rebuildable intermediates or whole virtual environments; retain dependency
lockfiles and qualified package artifacts instead. Verify the
archive checksum and member manifest before removing duplicate unpacked artifacts
or transport archives. Record which archive/member restores each removed control.
The experiment runner refuses directory captures containing `CMakeCache.txt`,
`build.ninja` or `pyvenv.cfg` before writing the archive. Select required flag
files, SDKs and images explicitly instead of capturing a generated tree.
Historical builds need not remain runnable. Keep compiler intermediates only in
active configurations; captured inspection/JIT objects remain evidence.
Routine passing-test executables are the exception to binary retention: the
bounded CTest runner retains their capsules only until the whole suite succeeds,
then keeps source pins, commands, results and image manifests without those
capsules. Explicitly retain calibration targets with `ctest.retain_images`.
Measured binaries, controls, failures, SDKs and wheels remain recoverable.
The research archive's approved retirement inventory records older test capsules
removed under the same policy; historical indices are unchanged and may refer to
these intentionally retired images.

Frozen artifacts may share hardlinks. Deduplication keeps every historical path
and byte, but writing one linked file would affect its copies. Restore or copy
evidence into an active workspace before modifying it. For a bounded cleanup,
use the installed `hardlink` CLI: first list duplicates with `--list-duplicates`,
then restrict application to those exact frozen paths. Use `--method memcmp`
and `--respect-xattrs`; preserve modes and ownership. Record SHA256 hashes before
and after, and verify every path. Exclude source snapshots and environments.
Do not consolidate active build or launch paths with frozen controls.

After freezing required artifacts, clear a reusable build with
`ninja -C build/dev -t clean` (or the corresponding sanitizer/experiment directory).
Ninja's clean tool works even when the storage guard rejects another build.
It keeps the source and build rules; the next build can reuse cached compilation.
Remove completed package run directories by exact path after freezing them.

The installation harness creates `build/qualify-install-*` runs. Preserve its
`qualified-artifacts.json` files in the frozen bundle, then remove disposable
environments and build output. Failed runs retain logs and source; keeping an
entire failed environment is unnecessary. Rerun `scripts/qualify_install.py`
through uv to qualify again. Never remove source, canonical frozen evidence,
active environments or toolchain/codec prefixes during cleanup.
