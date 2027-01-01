# Query measurements

## Repeat our measurements

These steps give you the numbers behind one table of the
[benchmark page](../docs/user/benchmarks.md), on your machine. You need
[uv](https://docs.astral.sh/uv/), CMake 3.28 or later, Ninja and a C++20 compiler. On Linux, also
install `numactl`, which binds every engine to the same cores. uv downloads Python and the engines.

Begin with TPC-H at scale factor 1, which takes minutes. The steps are the same at every size.

| Files | On disk, each set | While they are made |
| --- | ---: | ---: |
| TPC-H SF 1 | 0.25 GB | under 1 GB |
| TPC-H SF 10 | 2.5 GB | 3 GB |
| TPC-H SF 100 | 25 GB | 60 GB |
| ClickBench | 12 GB | 26 GB |

**1. Get the source of the commit that the page names.** It pins the version of every engine, and
`engines.py` has their settings.

```sh
git clone https://github.com/kenn-io/quixote.git && cd quixote
git switch --detach <commit>
```

**2. Build Quixote and make the `v1` files of TPC-H.** The command also runs a first, short comparison.

```sh
uv run benchmarks/tpch/run.py --scale 1 --threads 8
```

**3. Make the `v2` files** from them, with the same rows in the same order:

```sh
uv run --no-project benchmarks/prepare_parquet.py \
  --data-dir build/tpch-data/sf1 --out-dir build/tpch-data/sf1-v2 --threads 8
```

**4. Get the client of ClickHouse** if you want to measure it. [Comparing engines](#comparing-engines) has
the command. Everything else comes with uv.

**5. Measure both conditions.** Use as many threads as one socket has cores, and an `--out-dir` for each condition, set of
files and round:

```sh
uv run --no-sync python benchmarks/tpch/suite.py --condition warm-session \
  --data-dir build/tpch-data/sf1 --out-dir build/repeat/warm-session/tpch-1-v1/round-1 --threads 8 \
  --engines quixote-sql-open,duckdb-metadata-cache,clickhouse-local,chdb,datafusion-pushdown,polars
uv run --no-sync python benchmarks/tpch/suite.py --condition first-run \
  --data-dir build/tpch-data/sf1 --out-dir build/repeat/first-run/tpch-1-v1/round-1 --threads 8 \
  --engines quixote-sql-open,duckdb-metadata-cache,clickhouse-local,chdb,datafusion-pushdown,polars
```

Do the same with the `v2` files. Measure two more rounds with the engines in another order, some time
apart. On a machine that others use, add `--max-background-cpus 0.5`. The suite then waits until it is quiet.

**6. ClickBench** has its own files and suite. Polars does not run it. The first command downloads 14 GB and keeps
them in `raw`, which you can delete afterwards:

```sh
uv run --no-project benchmarks/clickbench/prepare.py build/clickbench-data/partitioned --download --threads 8
uv run --no-sync python benchmarks/clickbench/suite.py --condition warm-session \
  --data-dir build/clickbench-data/partitioned --out-dir build/repeat/warm-session/clickbench-v1/round-1 --threads 8 \
  --engines quixote-sql-open,duckdb-metadata-cache,clickhouse-local,chdb,datafusion-pushdown
```

**7. Compare.** Each engine has one result file for a round. `median_ms` in it is the time of a query, and `samples_ms` has the
single runs. Our times are in <!-- benchmarks: summary_file -->[`benchmarks.json`](https://github.com/kenn-io/quixote/blob/0c13565557c4ef3f1ad21c66ed989dc42b746ba0/benchmarks.json)<!-- /benchmarks --> as `queries_ms`. They are
medians over all runs of all rounds. Compare the ratio between two engines, and not their times,
unless you have the same processor. If a ratio differs from ours by more than your rounds do, please
[open an issue](https://github.com/kenn-io/quixote/issues) and attach your result files and `suite.json`.

To measure all of it at once, see [Measuring a whole set](#measuring-a-whole-set).

## Comparing engines

[How we benchmark](../docs/benchmarking.md) has the rules: what we measure, with which
settings, and what must be true before we publish a number. This page is about the tools.

`tpch/suite.py` and `clickbench/suite.py` run every engine on the same files,
threads and cores, check each answer, and write one result file per engine and
thread count. `engines.py` lists the configurations of the other engines, with
their settings, what each keeps in memory between queries and a link to its
documentation. A suite gives Quixote the memory limits and I/O threads of a program that
sets none. Unless `--engines` says otherwise, the suites run one
configuration per engine. To look at a sweep, draw it by thread count. The chart shows one
configuration of an engine and names its settings. If a directory holds more, choose with
`--engines`:

```sh
uv run --no-sync python scripts/publish_benchmarks.py local build/tpch-results/sf10
```

`--condition` is required, because it says what a time means:

- `warm-session`: each engine runs in one process, and every query once untimed before it
  counts.
- `first-run`: `first_run.py` starts a new process for every query. The clock starts when
  the engine runs but knows no table. The report has the time to register the tables that
  the query uses (`register_ms`), the time of the query (`query_ms`) and their sum. Before
  each process the driver reads what the page cache lacks of the files.

The condition is in the name of every result, such as `duckdb-64t-first-run.json`, and in
every report. A directory holds one condition. The chart code refuses a report without one,
and a chart that would mix the two. `suite.json` also records what each engine read from the
disk.

If an engine cannot run a query, it goes on with the next one, and `suite.json` records the
error and names each query that failed. Such a run is not a result and has no total. The times of
its other queries are in the `*.failed.json` that `suite.json` names. Then the suite goes on with the
next engine. It ends with an error, and running it again tries only what is missing. A result that the suite would measure differently today is
set aside as `*.failed.json`, at every thread count. So is a result during which other
programs kept more than `--max-background-cpus` of the socket busy over any 20 seconds.
Only `--lock` makes a suite record that for every query.

Our scripts call an engine from Python, and such a call can slow it down. With
`--check-clients` a suite also runs each query through the engine's own client,
at the highest thread count. It records both times in `suite.json` and fails if
our script is more than 5% slower in total, or 30% for a query of 100 ms or
more. DuckDB's client comes from PyPI. DataFusion's has to be built once. The suite
refuses to compare different versions. The one that counts is inside the Python package:
`datafusion` 55.0.0 contained DataFusion 55.2.0, and 56.0.0 contains 56.0.0.

```sh
# The project's own releases are built with these two options, and `cargo install` alone is not.
CARGO_PROFILE_RELEASE_LTO=true CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
  cargo install datafusion-cli --version 56.0.0 --locked --root build/clients
ln -s bin/datafusion-cli build/clients/datafusion-cli
```

If the check fails, find out whether our script is the cause. `bench_client.py --plain`
runs the same queries through the engine's Python package with nothing of ours
(`plain_datafusion.py`). If that takes as long as our script, the script is not the cause.
The engine then gets an entry in `EXPLAINED` in `bench_client.py` with the numbers, the
reason and a limit of its own. The entry ends with the version. The usual limit stays,
because an alarm is a reason to look.

A script that is more than 5% faster than the client raises a question in the output and
in `suite.json`, unless an entry answers it. The client may run with other settings or
contain other libraries, and then the check would not notice a slow script either.

With `--count-reads` a suite also runs each engine once under `strace`, untimed,
and records how often one query opens a file and reads its footer. That works for
DuckDB, DataFusion and Quixote. Polars and chDB map files into memory, and
`clickhouse-local` runs all executions of a query in one process.

Polars has no client of its own. For ClickHouse, `clickhouse-local` is the
client. chDB puts the same engine into a Python library, in a build of its own. The
two can differ: with ClickHouse 26.11.1 in both, chDB 4.5.1 took 52 s and `clickhouse-local`
31 s on TPC-H SF 100 at 64 threads. chDB 4.6.0 contains ClickHouse 26.12.1 and takes 32 s. We
measured both until Quixote 0.6.0, and only the client since then. The suites expect the client at `build/clients/clickhouse`:

```sh
mkdir -p build/clients && cd build/clients
release=https://github.com/ClickHouse/ClickHouse/releases/download/v26.12.11.7-stable
curl -fLO $release/clickhouse-common-static-26.12.11.7-amd64.tgz
curl -fL $release/clickhouse-common-static-26.12.11.7-amd64.tgz.sha512 | sha512sum -c
tar xzf clickhouse-common-static-26.12.11.7-amd64.tgz --strip-components=3 \
  clickhouse-common-static-26.12.11.7/usr/bin/clickhouse
```

Temporary files of all engines go to `build/tmp`, because `/tmp` is in memory on many
systems. Set `TMPDIR` for another place. `suite.json` records the directory and its
file system. When you start a runner without a suite, set it too if a query may not fit
in memory.

A sweep from 64 threads down to one takes hours. To share the machine, pass the
same lock file to every benchmark on it:

```sh
uv run --no-sync python benchmarks/tpch/suite.py \
  --condition warm-session --data-dir build/tpch-data/sf100 --out-dir build/tpch-results/duckdb \
  --engines duckdb,duckdb-metadata-cache --threads 64,32,16,8,4,2,1 \
  --max-background-cpus 0.5 --lock build/machine.lock
```

The suite takes the lock before it starts an engine. The engine gives it back
after the first query that ends 20 seconds or more into its turn, and takes it
again for the next one. Only CPU use during the turns counts as noise.

The bot that comments on pull requests, `benchmarks/tpch/pr_smoke.py`, takes the same file
with `--machine-lock`. It holds it for a whole comparison, with its builds. A warm session
that goes on after that has to read its files into memory again.

`quixote-sql` registers Parquet paths and reads their footers for every query.
`quixote-sql-open` registers opened scans, which keep their footers in memory
like DuckDB's metadata cache does. In a warm session it also opens the files before the
timer starts; the other engines open them for each query, which takes them very little
time. `quixote-sql-open-keys` also declares the
primary keys of the TPC-H specification, which Quixote then trusts without
checking them. Published rows declare none.

A warm session keeps one runtime and one session with its tables for all queries of Quixote,
as our DuckDB script keeps one connection (`--one-runtime` in the runners). The peak
memory of a query then comes from a profile of its first, untimed run.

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

### When a grouping shares partitions

`grouping_grid.py` compares two versions of Quixote in the cases that decide whether the threads of a
grouping hand their rows over to shared partitions. Run it for every change to that rule, against the last
release too: a filter on the last part of a table has made such changes twice as slow, and nothing else had
shown it. It makes its own tables of 50 million rows, and all cases take about three minutes for each thread count.
Give it the same folder twice to see how much the times scatter on your machine.

```sh
uv pip install --target build/old quixote-engine==0.7.1 pyarrow
uv pip install --target build/new dist/quixote_engine-*.whl pyarrow
uv run --no-sync python benchmarks/grouping_grid.py build/old build/new --threads 12 32
```

## Measuring a whole set

`whole_set.py` lists everything that the benchmark page needs from a machine, and measures
it. It needs a second checkout: the last release of Quixote with the benchmark scripts of
this one.

```sh
uv run --no-sync python benchmarks/whole_set.py --out build/sweeps/2026-12 \
  --release ../quixote-release --lock build/machine.lock
```

It starts with a trial of a few minutes: every engine once on SF 1, so each checkout needs those
files too. If a result is missing, or the script that writes the page would not accept it, the
command stops there and says why. The whole set takes 8 to 29 hours, depending on the machine.
Stop it when you like and start it again with the same command. `--missing` lists what the set
still needs. `--condition` measures one of the two conditions, and `--threads` picks thread
counts. A machine has to be in `MACHINES`, with its thread counts, its data and the load of
other programs that it may have.

`--part others --part release` measures what does not depend on `main`, so it can start before
we choose a commit. A suite goes on only at the commit where it began. So leave this checkout
where it is until the set is complete, and name a second one with `--main` for that commit.

## A billion taxi trips

TPC-H and ClickBench read files that one program wrote at one time. The taxi benchmark reads what grew over
twelve years: 154 files with 1,004,946,312 trips of New York's yellow taxis, from January 2014 to October 2026, as the city
publishes them. Some are compressed with GZIP and some with ZSTD. Columns change their type or come later, a few dates are
wrong, and some files say nothing about their smallest and largest values. `taxi/queries.py` has the 13 queries, each with a
sentence about what it stands for. Two of them need more memory than they get, so they write to disk.

The files take 14.6 GB. The queries need up to 11 GB more for a while, and a machine with 24 GB of memory. It has to be Linux.

```sh
uv run --no-project benchmarks/taxi/prepare.py build/taxi-data --download
uv run --no-sync python benchmarks/taxi/benchdb_runner.py build --build-out build/taxi --scratch-dir build/taxi-scratch
uv run --no-sync python benchmarks/taxi/benchdb_runner.py run --build-out build/taxi --corpus-dir build/taxi-data \
  --scratch-dir build/taxi-scratch --results-dir build/taxi-results --threads 8
```

The download takes one file at a time with a pause after each, because the city's server refuses faster clients. With
`--raw-dir`, `prepare.py` takes files that you already have. It accepts only the files whose checksum is in `files.json`.

Each query runs once without a clock and then two or three times. The three that write most to disk skip the
first of these runs. `taxi.json` in the results has the time, the CPU time and the peak of the memory for each
run. For queries that write to disk it also has how much they wrote. `queries.py` sets the memory limits, so a
new default of the engine does not change the numbers. Every answer is compared with `answers.json`, which was
checked with a second engine. `taxi/answers.py` makes that file again after a change of a query.

## Publishing results

`scripts/publish_benchmarks.py` writes every time, ratio, version and setting on
our pages. Commit the output directories of the suites to the `benchmark-data`
branch, name them in its `published.toml`, and check the branch out at
`build/benchmark-data`:

```toml
review = "reviews/engine-settings.md"
release = "0.5.1"
main = "<commit>"  # Quixote's results come from the release or from this commit.
version = "0.6.0"  # Optional: what this commit was released as. Without it the page says "main" and the commit.
rounds = ["sets/2026-12/epyc-7763", "sets/2026-12/ryzen-ai-9-hx-370"]  # With everything below.
older = "older-results.json"  # Optional.

[[chart]]
name = "tpch-sf100-totals"
kind = "totals"
title = "TPC-H SF 100, total of 22 queries"
at = [["tpch-100/epyc-7763/warm-session", 64]]
```

A chart is one of the functions in `scripts/draw_benchmarks.py`: `totals` (bars at
one thread count, for one or more machines), `scaling` (lines by thread count) or
`queries` (columns for every query, for the `engines` that it names). Its title
starts with the condition.

```sh
uv run --no-sync python scripts/publish_benchmarks.py collect build/benchmark-data
git -C build/benchmark-data add . && git -C build/benchmark-data commit
git -C build/benchmark-data push origin HEAD:benchmark-data
uv run --no-sync python scripts/publish_benchmarks.py write build/benchmark-data
```

`collect` writes `benchmarks.json` at the top of that branch and stops if a reader could
not trust the result. It needs:

- every engine, thread count, set of files, condition and round that `whole_set.py` lists,
  from every machine, and one more round where two are more than 5% apart
- for each data set, a warm session in which our script was about as fast as the engine's own
  client (`--check-clients`; DuckDB and DataFusion), or an entry in `EXPLAINED`
- a run with the engine's defaults, so that nobody has to guess what our settings do
- Quixote with its own limits for memory and I/O threads
- the same files and cores for everything in one table, and V2 files that were made from
  the V1 files beside them
- three timed runs of each query in every round, no failed or disturbed run left in a suite, and
  no copy of a result as another round
- a clean checkout, and other processes on at most half a CPU of the measured socket
- a review of the settings, kept on the branch and linked from the page

`older` names a JSON file for results that say no condition themselves. Each entry in its
`results` has the `file`, its `sha256`, the `condition`, and in `load` what we know about
other programs during the run. An entry with `set_aside` gives the reason why a result does
not count. The entry of a `suite.json` also says what went wrong in that suite. A result that is
not on the list is refused.

If an engine cannot run a query, look for the reason first. Then add an entry to
`published.toml`, and the page shows the failure in place of a time:

```toml
[[failure]]
data = "clickbench"
machine = "ryzen-ai-9-hx-370"
engine = "quixote-sql-open@0.5.1"  # Without a version, the commit of main.
query = "Q32"
short = "out of memory"  # In the cell of the query, and in place of a total.
error = "query working memory limit exceeded"  # As the suite recorded it, or a part of it.
note = "What a reader should know about it."
```

`collect` refuses a failure without an entry, an entry that nothing matches, and an engine that
fails in some rounds only. A failure needs as many rounds as a time. If the suite kept the times of
the other queries, the table per query shows them, and a second total below it counts only the queries
that every engine ran.

`write` fills in the markers and draws the charts, in light and dark. The pages link to
`benchmarks.json` in the commit that they are made from, so commit it before. The documentation
build runs `publish_benchmarks.py check`, which reads the file from that commit and fails if a page
or a chart differs from it.

## TPC-H and ClickBench files with Parquet V2 encodings

`prepare_parquet.py` rewrites a prepared dataset into a new directory with
DuckDB's `PARQUET_VERSION V2`. It keeps the row order, the configured row group
size and Zstd, and compares every value with the source before it publishes the
directory. Pass the new directory as `--data-dir` to any runner.

```sh
uv run --no-project benchmarks/prepare_parquet.py \
  --data-dir build/tpch-data/sf10 --out-dir build/tpch-data/sf10-v2 --threads 16
uv run --no-project benchmarks/tpch/bench_duckdb.py \
  --data-dir build/tpch-data/sf10-v2 --configuration duckdb-metadata-cache --out duckdb-v2.json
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
