---
type: Guide
title: "Quickstart"
description: "Run your first Quixote query from SQL, Python, ADBC, or C++20."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-29T16:35:00Z" }
---

# Quickstart

Run a complete query with Quixote from SQL, Python, ADBC, or C++20. For
time-series and checked agent queries on the same tables, see
[Sancho](sancho/index.md).

=== "SQL"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    Save this as `orders.py`:

    ```python
    --8<-- "examples/sql.py"
    ```

    ```sh
    uv run --no-project --python .venv/bin/python orders.py
    ```

    It prints the three regions with their totals: north 200, east 120 and west 75.

=== "Python"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    Save this as `values.py`:

    ```python
    --8<-- "examples/getting_started.py"
    ```

    ```sh
    uv run --no-project --python .venv/bin/python values.py
    ```

    It prints the plan and a table with the total 36 and 3 rows.

=== "ADBC"

    === "Install from PyPI"

        ```sh
        uv venv .venv --python 3.14
        uv pip install --python .venv/bin/python quixote-engine adbc-driver-manager pyarrow
        ```

        Save this as `adbc_query.py`:

        ```python
        --8<-- "examples/adbc_query.py"
        ```

        ```sh
        uv run --no-project --python .venv/bin/python adbc_query.py
        ```

        It prints the totals of two regions: east 120 and west 75.

    === "Install with dbc"

        ```sh
        dbc install quixote
        uv venv .venv --python 3.14
        uv pip install --python .venv/bin/python adbc-driver-manager pyarrow
        ```

        Save this as `adbc_dbc.py`:

        ```python
        --8<-- "examples/adbc_dbc.py"
        ```

        ```sh
        uv run --no-project --python .venv/bin/python adbc_dbc.py
        ```

        It prints the totals of two regions: east 120 and west 75.

        Once installed with [dbc](https://docs.columnar.tech/dbc/), any ADBC
        driver manager can load `quixote` directly. See
        [ADBC Quickstarts](https://github.com/columnar-tech/adbc-quickstarts/tree/by-database/quixote)
        to use it in 9+ other languages (C++, C#, Go, Java, JavaScript/TypeScript,
        Kotlin, R, Ruby, Rust, and Scala).

=== "C++20"

    Build and install the [C++ SDK](installation.md#c20-sdk) first, then run this in
    the same checkout:

    ```sh
    cmake -S examples/cpp -B build/quickstart -G Ninja -DCMAKE_PREFIX_PATH=/path/to/sdk
    cmake --build build/quickstart --target quixote_quickstart && ./build/quickstart/quixote_quickstart
    ```

    ```cpp
    --8<-- "examples/cpp/main.cc"
    ```

    It prints `total=36 rows=3`.

On Windows, write `.venv\Scripts\python.exe` for `.venv/bin/python`.
