# Query measurements

## Comparing engines

`tpch/suite.py` and `clickbench/suite.py` run every engine on the same files,
threads and cores, check each answer, and write one result file per engine and
thread count. `engines.py` names the configurations of DuckDB: `duckdb` has the
default settings, and `duckdb-metadata-cache` also keeps Parquet footers in
memory between queries. The suites run the second one unless `--engines` names
the other. A chart shows one configuration of an engine and names its settings.
If a directory holds both, choose with `--exclude-engine`.

A sweep from 64 threads down to one takes hours. To share the machine, pass the
same lock file to every benchmark on it:

```sh
uv run --no-sync python benchmarks/tpch/suite.py \
  --data-dir build/tpch-data/sf100 --out-dir build/tpch-results/duckdb \
  --engines duckdb,duckdb-metadata-cache --threads 64,32,16,8,4,2,1 \
  --max-background-cpus 0.5 --lock build/machine.lock
```

The suite takes the lock before it starts an engine. The engine gives it back
after the first query that ends 20 seconds or more into its turn, and takes it
again for the next one. Only CPU use during the turns counts as noise. `--lock`
does not work with the Quixote engines yet.

### Single statements

`compare_sql.py` times the statements of a SQL file in Quixote and DuckDB, on one
or more sets of the same files. Use it whenever a pull request or the notes give a
time of DuckDB for a statement, so that such times mean the same everywhere. It
alternates the engines in separate processes, checks that their answers agree, and
prints a Markdown table with the settings, versions, files and cores below it.
`--lock` takes a lock file once for each round and lets others in between, so keep a
round to a few minutes.

```sh
uv run --no-sync python benchmarks/compare_sql.py statements.sql \
  --files v1=build/tpch-data/sf10 --files v2=build/tpch-data/sf10-v2 \
  --threads 32 --max-background-cpus 1 --lock build/machine.lock --out comparison.json
```

Use files from one writer. DuckDB writes one page for each column chunk and
PyArrow writes many, and on long strings that alone can change a time by more
than the encodings do.

## TPC-H and ClickBench files with Parquet V2 encodings

`prepare_parquet.py` rewrites a prepared dataset into a new directory with
DuckDB's `PARQUET_VERSION V2`. It keeps the row order, the configured row group
size and Zstd, and compares every value with the source before it publishes the
directory. Pass the new directory as `--data-dir` to any runner.

```sh
uv run --no-project benchmarks/prepare_parquet.py \
  --data-dir build/tpch-data/sf10 --out-dir build/tpch-data/sf10-v2 --threads 16
uv run --no-project benchmarks/tpch/bench_duckdb.py \
  --data-dir build/tpch-data/sf10-v2 --parquet-metadata-cache --out duckdb-v2.json
```

The manifest of the new directory records each column's encodings and size
before and after. V2 stores integers, dates, timestamps and decimals as
`DELTA_BINARY_PACKED` and strings as `DELTA_LENGTH_BYTE_ARRAY`, but only where a
column chunk does not fit a dictionary. Neither benchmark has floating-point
columns. The recorded sizes count column data. DuckDB 2.1 also writes larger bloom filters than 2.0, so whole files can
grow while their columns shrink.

ClickBench files prepared by `clickbench/prepare.py` come from PyArrow. To see
the effect of the encodings alone, compare V2 with a `--parquet-version V1`
rewrite, not with those files.

To time another DuckDB release, create a separate environment and run the
runner with its Python:

```sh
uv venv build/duckdb-dev
uv pip install --python build/duckdb-dev duckdb==2.1.0.dev2612211253 pyarrow==26.0.0
build/duckdb-dev/bin/python benchmarks/tpch/bench_duckdb.py \
  --data-dir build/tpch-data/sf10-v2 --out duckdb-dev-v2.json
```

## Numeric grouping

`group_probe ENGINE ROWS CARDINALITY WORKERS CONTEXTS ITERATIONS SKEW` compares
Quixote `plain`/`tbb` with Acero's table source → keyed sum/count → table. Input
contains required int64 key/value columns, with value 1 and key `row % cardinality`.
Nonzero SKEW sends rows not divisible by 10 to key zero. Each query includes plan
construction and complete output materialization; input and workers are reused.
Quixote also exports its batches to Arrow inside timing. Both paths validate every
group against an independent count oracle outside timing, including empty input.
The Arrow pool is explicitly the system allocator. Source batches have 32,768
rows. Context counts constrain Quixote only; Acero chooses its own task/state layout.

The `kernels` mode runs context-local ingestion **sequentially** in round-robin
batch order, then merges into the largest table. It reports ingestion and merge
wall/CPU separately, local group counts and live ledger bytes after each phase.
Phase timing excludes binding, final validation and output materialization; it
is a cost diagnostic, not parallel engine throughput or peak-memory evidence.
Neither mode is the mixed-query performance gate. Use independent randomized
process orders and record CPU placement; do not overlap builds or profiling.
`QUIXOTE_GROUP_PROFILE` accepts an absolute new output path when libprofiler is
preloaded, for separate diagnostic runs.

## Filter/project and scalar reduction

Build against the qualified Arrow/Parquet/TBB SDK, outside the default build:

```sh
cmake -S . -B build/performance -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DCMAKE_PREFIX_PATH="$QUIXOTE_ARROW_PREFIX;$QUIXOTE_ZSTD_PREFIX" \
  -DQUIXOTE_BUILD_PARQUET=ON -DQUIXOTE_BUILD_ARROW_ADAPTER=ON \
  -DQUIXOTE_BUILD_TBB=ON -DQUIXOTE_BUILD_BENCHMARKS=ON
cmake --build build/performance
ctest --test-dir build/performance --output-on-failure
```

`query_probe` runs Quixote's plain or TBB executor, or a standard Acero
in-memory table source → filter → project → collecting sink. `--mode=sum`
adds scalar aggregation. The predicate is `x < 512`, the projection is `x + y`.
Generated input uses `x = row % 1024`, `y = 2*x + 1`; `--null-every=N` inserts
nulls independently in the two columns. Source morsels contain at most 32,768
rows. Parquet files must have the supported int64 columns `x` and `y` first.

```sh
build/performance/benchmarks/query_probe --engine=quixote --input=memory \
  --mode=project --rows=4194304 --cpu=5 --io=3 --contexts=8 --iterations=512
build/performance/benchmarks/query_probe --engine=tbb --input=parquet \
  --path=/path/to/input.parquet --mode=sum --iterations=242
```

Input generation/import and an independent scalar oracle run before timing.
Both engines construct each query inside timing; Quixote file planning/opening
is included. Input buffers and runtime workers are reused. Each iteration
releases the previous result, executes the full query, and retains its output.
The final result stays alive through complete ordered-value/null validation
outside timing. Parquet oracle reads warm the file cache deliberately. These
are repeated warm-file measurements, not cold-storage or first-query latency.
All Arrow pools explicitly use the system allocator; Quixote uses its normal
budgeted `new_delete_resource`. No allocator replacement is introduced.

Output is JSON: wall/process CPU, execution settings, complete-result row/null
counts and checksum, the first 16 output values, and memory counters. Q is
512 MiB and R is 1 GiB. `--io` is unused by the in-memory Acero query. Contexts
are a Quixote policy; Acero controls its own task granularity. These differences
must be retained when comparing results.

`--clients=N` runs N closed-loop callers sharing the same runtime/session (or
the same Acero executor). `--iterations` is total queries across all callers,
distributed evenly with any remainder; it must be at least N. Worker counts
stay fixed. `--query-mib=N` changes each Quixote query's budget; the default is
512, and the runtime limit stays 1024 MiB. Acero has no matching admission budget.
For example, four callers with `--query-mib=128` have room for four reservations;
the default budget would admit at most two, possibly fewer while results are held.

Caller threads are ready before timing begins; joining them is timed. Every
caller releases its previous result before starting another query and retains
its final result through full validation. JSON reports completed query count,
validated caller count, and each caller's query latencies, including construction
and previous-output release. Per-query clocks run for one caller too. These
latencies describe a closed-loop load. CPU profiling also covers caller setup, so profile timings
remain diagnostic. The original isolated baseline executable is preserved.

Add `--short-queries=128` to schedule short in-memory filter/project/sum queries
on the same runtime/executor during the long workload. Defaults are 4,096 rows,
an 8 MiB budget, one context, first arrival at 100,000 microseconds and arrivals
every 2,000 microseconds. Set these with `--short-rows`, `--short-query-mib`,
`--short-start-us` and `--short-period-us`. Zero period produces a burst.
Short input inherits `--null-every`; its scalar oracle and preflight run before
timing. Every short result remains alive through validation after timing.

Each short query has a prestarted caller thread, which sleeps until its scheduled
arrival and invokes the blocking public query API. Earlier queries cannot delay
later submissions by occupying a serial caller. Thread creation is outside timing;
waking, execution, return to the caller and joining are timed. These external
callers add scheduling overhead; they do not increase engine worker counts.
JSON `short_samples` records scheduled, submitted and completed times relative
to the start, plus whether long callers were still active at submission. Derive
both scheduled and actual-submission latency and report submission delay.
`long_elapsed_s` ends after long callers join; `elapsed_s` and process CPU include
draining short queries too. Do not compare only elapsed time if the schedule
outlasts the long workload. No engine admission timestamp is captured.

The frozen Acero file control records async future completion, whereas this
probe records return to a blocking caller. Their short-query tails are not a
matched comparison. This mode supports Quixote plain/TBB policy experiments
and the in-memory Acero path; it does not by itself qualify the mixed Acero gate.

The memory fields are diagnostic. H and metadata are observed after execution;
the Arrow pool records a peak, and process RSS includes initialization, the
oracle and validation. They measure different things. None establishes a
retained-memory improvement or a peak working-set comparison.

`compare.py` uses the preserved checkpoint20 fixture/commands and verifies all
131 protected control hashes before and after running. It runs tuned stock
CPU7/I/O1, same-split stock CPU5/I/O3, and the borrowed-page Arrow control, alongside
Quixote CPU5/I/O3 with eight contexts. The memory shape uses five CPU workers
for both engines. The two seven-block runs use independent fixed shuffle seeds;
work per process is fixed within each shape. It sets the preserved controls'
allocator to `system`, so these timings are not the historical mimalloc scores.

```sh
uv run --no-sync python benchmarks/compare.py \
  --probe build/performance/benchmarks/query_probe \
  --research-root /path/to/research-workspace --output /new/results/directory
```

Use `--check-only` to validate all eight cases once. Output directories must be
new. Preserve raw records, binary/source hashes and unsuccessful runs. This
isolated baseline does not complete the slice 2 gate: mixed workloads, admission,
short-query tails, cancellation timing and comparable peak-memory measurements
remain necessary.

For separate diagnostics, add `--trace=/new/absolute/trace.json` to a Quixote
probe. The Chrome trace contains CPU execution, executor-queue delay, real data
reads and caller-side metadata reads. Only traced runs use the wrappers; ordinary
timing uses the production executor and file paths. Trace collection adds locks
and allocations outside Q. Do not mix its times into the uninstrumented results.
`cpu_queue` measures the executor boundary, not runtime readiness or admission.
CPU spans include runtime bookkeeping as well as kernels; a read span includes
filesystem wait and copying.

The separate `write_probe` compares the numeric Parquet writer with official
Arrow. Its arguments are `ENGINE ROWS WORKERS ITERATIONS NULLABLE CODEC DIRECTORY
[ramp|noise|constant]`. Engines `arrow` and `arrow-batch` use PLAIN; `arrow-delta`
and `arrow-batch-delta` use DELTA_BINARY_PACKED. The batch variants submit 32K-row
record batches. All controls disable dictionary encoding and statistics, use V2
pages with 8K rows, 128K-row groups and Zstandard level 1 when selected.

Every writer file is read back through official Arrow outside timing. The probe
also checks actual page headers and reports PLAIN/delta page counts and file
bytes. Compare matching encodings as well as the original PLAIN control: less
data to compress is a change in work, not proof of a faster compression kernel.
Use the same pattern, nullability, resource limits and completion boundary.

CPU profiles use the existing gperftools installation:

```sh
LD_PRELOAD=/path/to/libprofiler.so build/performance/benchmarks/query_probe \
  --input=parquet --path=/path/to/input.parquet --mode=sum --iterations=400 \
  --profile=/new/absolute/query.prof
/path/to/pprof --text build/performance/benchmarks/query_probe /path/to/query.prof
```

Preserve the exact executable used for symbolization and an equal-work run with
profiling off. Process CPU samples can be biased toward particular workers;
they do not measure blocked wall time or I/O occupancy. Use read/CPU spans for
overlap. The harness and reported RSS units are currently qualified on Linux.

After a complete paired run, summarize it with:

```sh
uv run --no-sync python benchmarks/analyze.py /path/to/results \
  --trace /path/to/query-trace.json > build/comparison.json
```

Throughput ratios above one and CPU ratios below one favor the plain Quixote
pool. The analyzer retains both independent runs, all paired ranges and win
counts. Trace overlap unions intervals before counting them, so simultaneous
workers do not multiply elapsed time.
