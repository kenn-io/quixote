---
type: Guide
title: "Installation"
description: "Install the Quixote Python package, command line program, ADBC driver, or C++20 SDK."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T14:08:08Z" }
---

# Installation

Install Quixote as a Python package, a program for the command line, an ADBC
driver, or a C++ SDK. Put the package `quixote-engine` in its own virtual
environment and import it as `quixote`. An unrelated web framework uses the same
import name.

## Python wheel

Release 0.10.1 has wheels for CPython 3.11 through 3.15 on Linux with x86-64 or ARM
(`manylinux_2_28`), Apple Silicon with macOS 15 or later, and Windows x86-64. Linux on
ARM (`aarch64`) is, for example, AWS Graviton or a Linux container on a Mac.
The wheel has no Python dependencies. Add `pyarrow` to run the examples, which
pass PyArrow batches and tables.

=== "uv"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    uv run --no-project --python .venv/bin/python python -I -c 'import quixote; print(quixote.__version__)'
    ```

=== "pip"

    ```sh
    pip install quixote-engine pyarrow
    ```

To run a program with that environment, for example one that you copied from this
guide into `query.py`:

```sh
uv run --no-project --python .venv/bin/python query.py
```

On Windows, write `.venv\Scripts\python.exe` for `.venv/bin/python` in these
commands.

## Python from source

Requires `uv` and a C11/C++20 toolchain, for example GCC 11 or later on
Linux. Run these commands in a checkout of the repository:

```sh
git clone https://github.com/kenn-io/quixote.git
cd quixote
uv venv .venv --python 3.14
uv pip install --python .venv/bin/python . pyarrow
uv run --no-project --python .venv/bin/python python -I examples/getting_started.py
```

The standard wheel and source build omit Vortex. To read or write
[Vortex files](vortex.md), build the optional Vortex component.

## Command line program

To run SQL from a terminal or a script, take the program `quixote` from the
[latest release](https://github.com/kenn-io/quixote/releases/latest). It is one file and
does not need Python. The Python package has it, too. With `uv`, you can run it without
an installation:

```sh
uvx quixote-engine "SELECT 42 AS answer"
```

The package named `quixote` on PyPI is another project, so do not run `uvx quixote`.

See [Command line](command.md) for each system, and for what the program can do.

## ADBC driver

To run SQL from another language or ADBC tool, install the standalone driver
from the ADBC driver registry with [dbc](https://docs.columnar.tech/dbc/):

```sh
dbc install quixote
```

Any ADBC driver manager can then load `quixote` without Python. See
[ADBC](adbc.md) for examples. The registry can offer a new release later than
PyPI. `SELECT version()` tells which one you have. The Python wheel also
includes the driver.

## C++20 SDK

Requires CMake 3.28 or later, Ninja and a C++20 toolchain, for example GCC 11 or
later on Linux. Standalone SDKs are qualified for Linux and macOS. The Windows
SDK is not yet qualified. The SDK installs static libraries, and its C++ ABI may
change between revisions. Run these commands in a checkout of the repository:

```sh
cmake -S . -B build/sdk -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DQUIXOTE_BUILD_PARQUET=ON -DBUILD_TESTING=OFF
cmake --build build/sdk --parallel 4
cmake --install build/sdk --prefix "$PWD/prefix" --component Development
```

Pass the installed prefix with `-DCMAKE_PREFIX_PATH=...` when building
`examples/cpp`. Core and Arrow C interchange need no `libarrow` or Python. The
Parquet target bundles its codecs.

On Linux, link your program with the GCC that built the SDK, or a newer one. A
program that you build on a new system may not start on an older one: built on
Ubuntu 24.04, it needs glibc 2.38 or newer.

### Optional CMake components

| Build option | CMake component | Link target | Use |
| --- | --- | --- | --- |
| `QUIXOTE_BUILD_PARQUET=ON` | `parquet` | `Quixote::parquet` | Read and write Parquet files: `<quixote/parquet.h>`, see [Parquet](parquet.md) |
| `QUIXOTE_BUILD_ADBC`, on by default | `adbc` | `Quixote::adbc` | Link the ADBC driver into your program: `<quixote/adbc.h>`, see [ADBC](adbc.md#c-and-c) |
| `QUIXOTE_BUILD_VORTEX=ON` | `vortex` | `Quixote::vortex` | Read and write local [Vortex files](vortex.md): `<quixote/vortex.h>` |
| `QUIXOTE_BUILD_TBB=ON` | `tbb` | `Quixote::tbb` | Use shared oneTBB in place of the default thread pool: create the runtime with `MakeTbbRuntime(options)` from `<quixote/tbb.h>` |
| `QUIXOTE_BUILD_ARROW_ADAPTER=ON` | `arrow_adapter` | `Quixote::arrow` | Convert Apache Arrow C++ `RecordBatch` and reader objects with `FromArrow` and `ToArrow` from `<quixote/arrow.h>` |

Request each component that you link, for example with
`find_package(Quixote CONFIG REQUIRED COMPONENTS parquet adbc)`. Without the
request, its target does not exist. The Arrow adapter is only for programs that
use Arrow's own C++ classes. `Quixote::interchange` exchanges
[Arrow data through the C interface](cpp.md#exchange-arrow-data) without `libarrow`.
Python builds with TBB enabled accept `Runtime(cpu_executor="tbb")`. If such a
process forks, the child can hang when it ends, because oneTBB then waits for a
thread that the child does not have. End the child with `os._exit()`, as
`multiprocessing` does, or start a new program in it, as `subprocess` does. The
default thread pool does not have this.
