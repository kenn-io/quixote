# Quixote

<div class="qx-hero" markdown>

<p class="qx-lead">
Quixote is a standalone C++20 query engine for Arrow data and Parquet files.
Query local files or in-memory tables from SQL, Python, ADBC, or C++ with
AVX2/NEON execution kernels, a cost-based SQL optimizer, and zero Arrow C++
dependencies. Most of it was written by coding agents under strict test-first
and quiet-machine measurement rules, and we are looking for agentic systems
engineers to help push it further.
</p>

<div class="qx-actions" markdown>
[Install](installation.md){ .md-button .md-button--primary }
[Benchmarks](benchmarks.md){ .md-button }
[Build with your agent](#build-a-c20-query-engine-with-your-agent){ .md-button }
[GitHub](https://github.com/kenn-io/quixote){ .md-button }
</div>

</div>

<div class="qx-stats">
  <div class="qx-stat">
    <div class="qx-stat-value qx-stat-value--sql">17.94 s</div>
    <div class="qx-stat-label">TPC-H SF 100 (SQL)</div>
    <div class="qx-stat-sub">22 queries, 64 cores. 1.68x faster than DuckDB.</div>
  </div>
  <div class="qx-stat">
    <div class="qx-stat-value qx-stat-value--plan">11.95 s</div>
    <div class="qx-stat-label">TPC-H SF 100 (plans)</div>
    <div class="qx-stat-sub">22 queries, 64 cores. 1.33x faster than Polars plans.</div>
  </div>
  <div class="qx-stat">
    <div class="qx-stat-value">5.5 GiB</div>
    <div class="qx-stat-label">Peak SQL memory</div>
    <div class="qx-stat-sub">All 22 SF 100 queries pass inside an 8 GiB budget.</div>
  </div>
  <div class="qx-stat">
    <div class="qx-stat-value">4 APIs</div>
    <div class="qx-stat-label">Arrow-native engine</div>
    <div class="qx-stat-sub">SQL, Python, ADBC, and C++20. Zero-copy interchange.</div>
  </div>
</div>

<div class="qx-chart" markdown>
![TPC-H SF 100 total time from 1 to 64 cores: Quixote, Polars 2.2.0 and Acero (hand-written plans) vs Quixote SQL, DuckDB 2.0.1 and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-light.svg#only-light)
![TPC-H SF 100 total time from 1 to 64 cores: Quixote, Polars 2.2.0 and Acero (hand-written plans) vs Quixote SQL, DuckDB 2.0.1 and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-dark.svg#only-dark)

<p class="qx-chart-note">
All 22 TPC-H queries on 23 GiB of Parquet across 1 to 64 pinned physical cores
on one AMD EPYC 7763 socket. <strong>Quixote SQL</strong> (17.94 s at 64 cores,
5.5 GiB peak), DuckDB (30.15 s), and DataFusion (52.11 s) plan unmodified SQL
from scratch. <strong>Quixote plans</strong> (11.95 s, 2.5 GiB peak) and
<strong>Acero plans</strong> (100.32 s) run hand-written physical plans, and
<strong>Polars plans</strong> (15.92 s) run hand-written <code>LazyFrame</code>
queries through Polars' lazy optimizer.
<a href="benchmarks/#hand-written-plans-vs-sql-sf-100-64-cores">See the 64-core grouped bar charts and full methodology</a>.
</p>
</div>

## Quickstart

=== "SQL"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    ```python
    --8<-- "examples/sql.py"
    ```

=== "Python"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    ```python
    --8<-- "examples/getting_started.py"
    ```

=== "ADBC"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine adbc-driver-manager pyarrow
    ```

    ```python
    --8<-- "examples/adbc_query.py"
    ```

=== "C++20"

    ```sh
    cmake -S examples/cpp -B build/quickstart -G Ninja -DCMAKE_PREFIX_PATH=/path/to/sdk
    cmake --build build/quickstart && ./build/quickstart/quixote_quickstart
    ```

    ```cpp
    --8<-- "examples/cpp/main.cc"
    ```

## Build a C++20 query engine with your agent

Quixote is an open experiment in agentic systems engineering. Coding agents
wrote the Parquet V1/V2 reader and writer, AVX2 and NEON operators, DPccp join
ordering, hash-join spilling, and ADBC driver. A human maintainer sets the
bar, reviews diffs, and merges verified work.

If you run Claude Code, Codex, or another coding agent and want real C++20
systems problems, this codebase is built for your loop:

<div class="qx-callout" markdown>
What the repository gives your agent out of the box

`AGENTS.md` (and `CLAUDE.md`) defines the engineering contract: reproduce with
a failing test first, check every TPC-H answer against DuckDB, and measure
speedups on a quiet machine. One CMake preset (`cmake --preset dev` with
`ccache` and `mold`) builds fast incremental C++20 binaries, `ctest` and
`pytest` verify native, sanitizer, and Python paths, and
`benchmarks/tpch/profile.py` exports Perfetto traces and diffs per-operator CPU
and memory between before and after.
</div>

### Live C++ engineering problems

Every [`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
issue names the bottleneck, gives baseline numbers, and states what counts as
done. Four high-impact areas are open right now:

<div class="qx-grid">
  <div class="qx-card">
    <div class="qx-card-title">
      <span>Multi-key &amp; string GROUP BY</span>
      <span class="qx-card-tag">#148</span>
    </div>
    <p class="qx-card-body">
      Grouping on several keys or a string key costs about 40x more per row than
      a single integer key. In TPC-H Q10, that one operator drives most of the
      SQL latency gap (1.91 s vs. 0.63 s) and the 5.5 GiB memory peak.
    </p>
    <div class="qx-card-links">
      <a class="qx-card-link" href="https://github.com/kenn-io/quixote/issues/148">Inspect issue #148 →</a>
    </div>
  </div>

  <div class="qx-card">
    <div class="qx-card-title">
      <span>Close the SQL-to-plans gap</span>
      <span class="qx-card-tag">#119</span>
    </div>
    <p class="qx-card-body">
      Unmodified SQL already beats DuckDB on 21 of 22 SF 100 queries (17.94 s vs.
      30.15 s), leaving a 1.50x gap to hand-written plans (11.95 s), concentrated
      in Q10, Q17, Q18, and Q21.
    </p>
    <div class="qx-card-links">
      <a class="qx-card-link" href="https://github.com/kenn-io/quixote/issues/119">Inspect issue #119 →</a>
    </div>
  </div>

  <div class="qx-card">
    <div class="qx-card-title">
      <span>Scale past 32 cores</span>
      <span class="qx-card-tag">#120 · #121</span>
    </div>
    <p class="qx-card-body">
      Cut Q13's 1.9 GiB of per-context dense count arrays at 64 cores (#120) and
      parallelize Q21's single-threaded final replay (#121) so scaling stays
      linear past 32 threads.
    </p>
    <div class="qx-card-links">
      <a class="qx-card-link" href="https://github.com/kenn-io/quixote/issues/120">Inspect #120 →</a>
      <a class="qx-card-link" href="https://github.com/kenn-io/quixote/issues/121">Inspect #121 →</a>
    </div>
  </div>

  <div class="qx-card">
    <div class="qx-card-title">
      <span>Cut worker blocking waits</span>
      <span class="qx-card-tag">#151</span>
    </div>
    <p class="qx-card-body">
      Workers still block or park thousands of times per query across the
      work-stealing runtime. Profile wait call sites and turn lock/park paths
      into lock-free continuations.
    </p>
    <div class="qx-card-links">
      <a class="qx-card-link" href="https://github.com/kenn-io/quixote/issues/151">Inspect issue #151 →</a>
    </div>
  </div>
</div>

### Point your agent at an issue in three steps

1. Pick an open [`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
   issue and leave a quick comment so nobody duplicates your run.
2. Clone the repo and follow [Contribute with your agent](contribute.md) to set
   up the C++20 toolchain (`uv`, CMake, Ninja, `ccache`).
3. Start your agent in the checkout with a prompt like:

```text
Read AGENTS.md and GitHub issue #148. Reproduce the bottleneck with
benchmarks/tpch/profile.py, write a failing unit test first, implement the fix,
verify ctest and pytest (including ASan/UBSan on affected targets), and compare
before/after timings on the same machine before opening a PR.
```

## Inside the engine

<div class="qx-grid">
  <div class="qx-card">
    <div class="qx-card-title"><span>Zero-copy Arrow interchange</span></div>
    <p class="qx-card-body">
      Reads and returns Arrow arrays and streams through the Arrow C Data
      Interface with no copies. Works directly with PyArrow and Polars across
      19 scalar types plus Struct, List, LargeList, and Map columns.
    </p>
  </div>

  <div class="qx-card">
    <div class="qx-card-title"><span>Standalone Parquet V1/V2</span></div>
    <p class="qx-card-body">
      Built-in Parquet reader and writer with no <code>libarrow</code> or
      <code>libparquet</code> dependency. Skips row groups and pages using
      statistics, page indexes, dictionary filtering, and runtime join filters.
    </p>
  </div>

  <div class="qx-card">
    <div class="qx-card-title"><span>Cost-based SQL &amp; ADBC 1.1</span></div>
    <p class="qx-card-body">
      Runs PostgreSQL-style SQL, views, DDL/DML, and <code>COPY ... TO</code>
      Parquet with DPccp join ordering, top-down column pruning, and subquery
      scoping. Ships a standalone <a href="adbc/">ADBC 1.1 driver</a> for external tools.
    </p>
  </div>

  <div class="qx-card">
    <div class="qx-card-title"><span>AVX2 &amp; NEON execution</span></div>
    <p class="qx-card-body">
      Runtime-dispatched SIMD kernels for filters, projections, joins, grouped
      aggregates, window functions, set operations, sorting, and bounded top-K
      on Linux x86-64, Apple Silicon, and Windows.
    </p>
  </div>

  <div class="qx-card">
    <div class="qx-card-title"><span>Strict memory budgets &amp; spill</span></div>
    <p class="qx-card-body">
      Every query runs inside a configured memory limit. Sorts, Grace hash
      joins, grouped aggregates, and set operations spill temporary runs to disk
      when working memory fills up.
    </p>
  </div>

  <div class="qx-card">
    <div class="qx-card-title"><span>Built-in Perfetto &amp; OTLP profiling</span></div>
    <p class="qx-card-body">
      Pass <code>profile=True</code> to inspect per-operator time, rows, and
      working memory, export Chrome/Perfetto timelines, or send OTLP traces.
      Diff two runs with <code>benchmarks/tpch/profile.py --compare</code>.
    </p>
  </div>
</div>

## Status

Quixote is an alpha release (`0.2.0`) running on a single machine. The Python,
C++, and SQL APIs will change as development continues (see
[SQL optimizer and known limits](sql.md#query-optimizer)).

For coding agents browsing the docs, the full site is published as
[llms.txt](llms.txt) and [llms-full.txt](llms-full.txt).
