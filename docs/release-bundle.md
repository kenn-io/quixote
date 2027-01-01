# Quixote candidate

This directory contains candidate wheels and C++ SDKs for Quixote.
`qualification.json` identifies the source and build. `SHA256SUMS` lists the
supplied files. The source archive includes the build configuration and lockfile.

Verify the files with `sha256sum --check SHA256SUMS` on Linux, or
`shasum -a 256 --check SHA256SUMS` on macOS.

Python wheels support regular CPython 3.11–3.15 on Linux x86-64 and ARM (manylinux 2.28),
Apple Silicon (macOS 15 Sequoia or newer), and Windows x86-64. No compiler, Arrow C++ installation
or TBB library is needed for Python. C++ applications need a compatible compiler
and standard library for the chosen SDK.

## Python

Run these commands from this directory. uv selects the wheel for your interpreter
and platform; `--no-index` installs only the supplied package.

```sh
uv venv .venv --python 3.14
uv pip install --python .venv/bin/python --no-index \
  --find-links wheels/linux --find-links wheels/linux-aarch64 \
  --find-links wheels/macos --find-links wheels/windows quixote-engine
uv run --no-project --python .venv/bin/python python -I -c 'import quixote; print(quixote.__version__)'
```

For the examples, install the optional PyArrow consumer:

```sh
uv pip install --python .venv/bin/python pyarrow==26.0.1
uv run --no-project --python .venv/bin/python python -I examples/getting_started.py
uv run --no-project --python .venv/bin/python python -I examples/parquet_roundtrip.py
uv run --no-project --python .venv/bin/python python -I examples/tpch/q6.py data/tpch_q6.parquet
```

The first example returns total **36** and rows **3**. The Parquet example returns
IDs **1, 3, 4** and values **10, 30, 40**. The supplied Q6 fixture returns
revenue **19.0000**.

The `quixote-engine` distribution imports as `quixote`. Do not install the
unrelated Quixote web framework in the same environment.

## C++

Choose `sdk/linux` for x86-64, `sdk/linux-aarch64` for ARM, or `sdk/macos`. For example, on Linux:

```sh
cmake -S examples/cpp -B build/cpp -G Ninja \
  -DCMAKE_PREFIX_PATH="$PWD/sdk/linux"
cmake --build build/cpp --parallel 4
./build/cpp/quixote_quickstart
./build/cpp/quixote_table_source
./build/cpp/quixote_parquet_upload
./build/cpp/quixote_catalog
./build/cpp/quixote_catalog_versions
./build/cpp/quixote_catalog_insert
./build/cpp/quixote_catalog_change
./build/cpp/quixote_catalog_transaction
./build/cpp/quixote_catalog_create
./build/cpp/quixote_catalog_cancel
./build/cpp/quixote_table_function
./build/cpp/quixote_scalar_function
./build/cpp/quixote_merge_sets
```

Expected output: `total=36 rows=3`, then `events=5, sent 5` and
`latest=98, sent 33`, then `rows=3 parts=1 visible=1` and what the file says
about its columns, then `lookup: eu.orders` and `total=55`, `now=140` and
`change=20`, `copied=2` and `refused, orders=4`, `changed=10 deleted=11` and `left=9`,
three lines that end with `committed: mine=2/42 other=2/42`, `large=2` and `orders are gone`,
`cancelled`, then `total=47055`, `pairs=3` and an error on purpose about the name 'roots',
then `most=2`, then `home: visits=12, users=4` and `shop: visits=2, users=1`. On Apple
Silicon, use `sdk/macos` instead.
The SDK includes Parquet and its private static codecs. Request the CMake
`parquet` component and link `Quixote::parquet` to read or write Parquet files.
This bundle does not contain the optional Arrow C++ adapter or TBB executor.
The SDK for Linux is built on Ubuntu 24.04. To link with it you need GCC 13 or later, and
its shared ADBC driver needs glibc 2.38. The driver in the Python wheel does not.

## Guide and limits

Run a local HTTP server to read the guide.

```sh
uv run --no-project --python .venv/bin/python python -m http.server --bind 127.0.0.1 --directory docs 8000
```

Open `http://127.0.0.1:8000/`. Agents can
read `docs/llms.txt` and `docs/llms-full.txt` directly. The guide covers
scalar and nested types, joins, sorting, windows, disk spilling and supported
Parquet encodings. Build queries with the Python or C++ API, SQL, or the ADBC
driver.

The `evidence/` directory and wheel evidence contain qualification receipts,
native test images and build flags. See `CHANGELOG.md` for the release scope.
