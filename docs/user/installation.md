---
type: Guide
title: "Installation"
description: "Install the Quixote Python package, ADBC driver, or C++20 SDK."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:42:53Z" }
---

# Installation

Install Quixote as a Python package, ADBC driver, or C++ SDK. Put
`quixote-engine` in its own virtual environment and import it as `quixote`. An
unrelated web framework uses the same import name.

## Python wheel

Prebuilt wheels cover CPython 3.11 through 3.15 on Linux x86-64
(`manylinux_2_28`), Apple Silicon with macOS 15 or later, and Windows x86-64.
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

## Python from source

Requires `uv` and a C11/C++20 toolchain:

```sh
uv venv .venv --python 3.14
uv pip install --python .venv/bin/python . pyarrow
uv run --no-project --python .venv/bin/python python -I examples/getting_started.py
```

The standard wheel and source build omit Vortex. To read or write
[Vortex files](vortex.md), build the optional Vortex component.

## ADBC driver

To run SQL from another language or ADBC tool, install the standalone driver
from the ADBC driver registry with [dbc](https://docs.columnar.tech/dbc/):

```sh
dbc install quixote
```

Any ADBC driver manager can then load `quixote` without Python. See
[ADBC](adbc.md) for examples. The Python wheel also includes the driver.

## C++20 SDK

Requires CMake 3.28 or later and a C++20 toolchain. Standalone SDKs are
qualified for Linux and macOS. The Windows SDK is not yet qualified. The SDK
installs static libraries, and its C++ ABI may change between revisions.

```sh
cmake -S . -B build/sdk -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DQUIXOTE_BUILD_PARQUET=ON -DBUILD_TESTING=OFF
cmake --build build/sdk --parallel 4
cmake --install build/sdk --prefix "$PWD/prefix" --component Development
```

Pass the installed prefix with `-DCMAKE_PREFIX_PATH=...` when building
`examples/cpp`. Core and Arrow C interchange need no `libarrow` or Python. The
Parquet target bundles its codecs.

### Optional CMake components

| Build option | CMake component | Link target | Use |
| --- | --- | --- | --- |
| `QUIXOTE_BUILD_PARQUET=ON` | `parquet` | `Quixote::parquet` | Read and write local Parquet files |
| `QUIXOTE_BUILD_VORTEX=ON` | `vortex` | `Quixote::vortex` | Read and write local [Vortex files](vortex.md) |
| `QUIXOTE_BUILD_TBB=ON` | `tbb` | `Quixote::tbb` | Use shared oneTBB in place of the default thread pool |
| `QUIXOTE_BUILD_ARROW_ADAPTER=ON` | `arrow_adapter` | `Quixote::arrow` | Use Apache Arrow C++ `RecordBatch` and reader objects |

Request components with `find_package(Quixote CONFIG REQUIRED COMPONENTS parquet)`.
Python builds with TBB enabled accept `Runtime(cpu_executor="tbb")`.
