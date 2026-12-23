# Quixote benchmark data

Result files written by Quixote's benchmark harness. This branch has no code
and shares no history with `main`. Nothing here is built, tested or shipped.

Result files stay off `main` and off code branches. The charts on the
benchmarks page are drawn from a checkout of this branch:

```sh
git fetch origin benchmark-data
git worktree add build/benchmark-data benchmark-data
uv run scripts/render_benchmark_charts.py
```

## What is here

Every directory under `tpch/` is the output directory of one run of the
harness, copied whole and never edited. Each `suite.json` records the source
commit, the exact command for every run and the CPUs it was bound to.

| Directory | What it holds |
| --- | --- |
| `tpch/sf100-8t/` | SF 100 at 8 threads on a Linux workstation and an Apple M4 laptop, from commit `8c70ca9`. These runs predate the suite, core pinning and the Acero runner. |
| `tpch/sf100-scaling/sweep/` | The first core-scaling sweep on one socket of a dual AMD EPYC 7763 server: four engines at 64 down to 2 cores. Its Quixote runs predate the high-thread contention fix (`c9a3c4e`). |
| `tpch/sf100-scaling/rerun/` | The same host and data after that fix: Quixote at every core count from 64 down to 1, plus the 1-core DuckDB and Acero runs the sweep had not reached. |
| `tpch/sf100-scaling/2026-12-04-d6ed218/` | The first sweep with quiet-machine measurements and hashed reports, on the same server: four engines at 64 down to 2 cores, and Quixote at 1 core. Quixote is built from `d6ed218`, before the fixes for scaling past 32 cores (`ac770db`). The sweep was stopped before the other engines' 1-core runs. DataFusion timed out at 2 cores after 90 minutes. |
| `tpch/sf100-scaling/2026-12-05-755d70a/` | Quiet-machine sweep on the same AMD EPYC 7763 server (one socket, pinned physical cores, other-process CPU <= 0.24%): Quixote (`755d70a`, after the scaling-past-32-cores and parallel join-build work), DuckDB 2.0.1 and Arrow Acero 26.0.0 from 64 down to 1 core, plus DataFusion 55.0.0 from 64 down to 4 cores (timed out at 2 cores after 90 minutes). Reusable as a verified `--baseline-dir` for subsequent same-host Quixote sweeps. |
| `tpch/sf100-scaling/2026-12-06-6337f6b/` | Quiet-machine Quixote-only sweep on the same AMD EPYC 7763 server and SF 100 dataset (one socket, pinned physical cores, other-process CPU <= 0.21%): Quixote (`6337f6b`, including BETWEEN pruning, RightSemi/RightAnti joins, late-materialized TopK, whole-plan column pruning, and parallel TopK) from 64 down to 1 core. Overlays onto `2026-12-05-755d70a` via `--baseline-dir`. |
| `tpch/sf100-scaling/2026-12-06-6337f6b-sql/` | 64-core SF 100 `eval.py --frontend sql` run on the same AMD EPYC 7763 server, commit `6337f6b`, and dataset hash with `suite.py`'s default 8 GiB per-query cap: 12/22 queries pass (36.38 s), 10/22 hit the 8 GiB cap. |
| `tpch/sf100-scaling/2026-12-06-6337f6b-sql-128g/` | 64-core SF 100 `eval.py --frontend sql` run on the same AMD EPYC 7763 server, commit `6337f6b`, and dataset hash with a 128 GiB server budget (socket 0 has 251 GiB RAM): **22/22 queries pass** in 201.41 s total (peak working memory 52.4 GiB on Q17), compared with 12.52 s (peak 2.5 GiB) for the 22 hand-written plans. |
| `tpch/sf100-scaling/2026-12-06-polars-2.2.0/` | Quiet-machine Polars 2.2.0 hand-written LazyFrame sweep (`engine="auto"`) on the same AMD EPYC 7763 server and SF 100 dataset (one socket, pinned physical cores, other-process CPU <= 0.22%, 0.00% on 64–2 cores): 15.92 s @ 64c, 22.83 s @ 32c, 41.58 s @ 16c, 78.21 s @ 8c, 147.45 s @ 4c, 282.10 s @ 2c, 543.98 s @ 1c (22/22 verified at every core count). Reusable via `--baseline-dir` alongside `2026-12-05-755d70a`. |
| `tpch/sf100-scaling/2026-12-07-045a15f/` | Quiet-machine Quixote plans + Quixote SQL sweep on the same AMD EPYC 7763 server and SF 100 dataset (one socket, pinned physical cores, default 16 GiB / 8 GiB budget, other-process CPU <= 0.24%, 0.00% on 64–16 cores): Quixote (`045a15f`) hand-written plans (`11.95 s` @ 64c to `382.42 s` @ 1c, peak `2.54 GiB`) and unmodified SQL (`17.94 s` @ 64c to `452.50 s` @ 1c, peak `5.45 GiB`, 22/22 verified inside the 8 GiB per-query budget at every core count). Overlays onto `2026-12-06-polars-2.2.0` and `2026-12-05-755d70a` via repeatable `--baseline-dir`. |
| `tpch/sf100-scaling/2026-12-08-483c304/` | Quiet-machine Quixote plans + Quixote SQL sweep on the same AMD EPYC 7763 server and SF 100 dataset (one socket, pinned physical cores, default 16 GiB / 8 GiB budget, other-process CPU <= 0.24%, 0.00% on 64–32 cores): Quixote (`483c304`, including primary-key GROUP BY reduction #170, group-below-join #172, outer-group subquery rewrite #175, decimal/filter optimizations #163–#169, and key-word sort #177) hand-written plans (`11.97 s` @ 64c to `382.37 s` @ 1c, peak `2.54 GiB`) and unmodified SQL (`16.15 s` @ 64c to `422.42 s` @ 1c, peak `2.68 GiB`, beating DuckDB on all 22 queries at 64 cores). Overlays onto `2026-12-06-polars-2.2.0` and `2026-12-05-755d70a` via repeatable `--baseline-dir`. |
| `tpch/sf100-scaling/2026-12-08-chdb-4.5.1/` | Quiet-machine chDB 4.5.1 (`chdb-core 26.11.1`, embedded ClickHouse) SQL sweep on the same AMD EPYC 7763 server and SF 100 dataset (one socket, pinned physical cores, `join_use_nulls=1`, other-process CPU <= 0.07%, 0.00% on 64–4 cores): `54.04 s` @ 64c, `68.97 s` @ 32c, `109.00 s` @ 16c, `192.93 s` @ 8c, `366.17 s` @ 4c, `700.87 s` @ 2c (22/22 verified at 64–2 cores; timed out at 1 core after 90 minutes on Q21). Reusable via `--baseline-dir`. |
| `tpch/sf100-scaling/2026-12-13-95e5d5f/` | Quiet-machine Quixote plans + Quixote SQL sweep on the same AMD EPYC 7763 server and SF 100 dataset (one socket, pinned physical cores, default 16 GiB / 8 GiB budget, other-process CPU <= 0.24%): Quixote (`95e5d5f`, post-#318) hand-written plans (`10.93 s` @ 64c to `370.30 s` @ 1c, peak `2.44 GiB`) and unmodified SQL (`13.69 s` @ 64c to `395.97 s` @ 1c, peak `2.44 GiB`, beating DuckDB, DataFusion, and chDB on all 22 queries at 64 cores and faster than Polars hand-written plans). Overlays onto `2026-12-06-polars-2.2.0`, `2026-12-05-755d70a`, and `2026-12-08-chdb-4.5.1`. |
| `tpch/sf100-scaling/2026-12-14-faa130c/` | Quiet-machine Quixote `0.5.0` (`faa130c`) plans + SQL sweep on the same AMD EPYC 7763 server and SF 100 dataset (one socket, pinned physical cores, default 16 GiB / 8 GiB budget): hand-written plans (`10.71 s` @ 64c to `367.96 s` @ 1c, peak `1.37 GiB` at 64c) and unmodified SQL (`13.01 s` @ 64c to `393.61 s` @ 1c, peak `1.78 GiB` at 64c). Paired 8–64 core Parquet vs. Vortex SQL comparison archived under `2026-12-14-faa130c-formats/` (`13.09 s` Parquet vs. `12.28 s` Vortex at 64c; `52.73 s` vs. `36.95 s` at 8c). |
| `tpch/m5max/` | Apple M5 Max (18 cores: 6 super + 12 performance, 128 GiB, macOS) TPC-H SF 1, SF 10, and SF 100 sweeps at 18 and 8 threads: six-engine baselines (`2026-12-13-f263f51`), post-#318 (`2026-12-13-95e5d5f`), and `0.5.0` (`2026-12-14-faa130c`: SF 100 18t `15.90 s` plans / `17.19 s` SQL vs Polars `21.85 s`, DuckDB `27.15 s`, DataFusion `41.49 s`, chDB `53.32 s`). |
| `tpch/ryzen-ai-9-hx-370/` | Linux mini-PC (AMD Ryzen AI 9 HX 370, 12 cores, 28 GiB RAM, pinned physical cores) TPC-H SF 1, SF 10, and SF 100 sweeps at 12 and 8 cores: six-engine baselines (`2026-12-13-f263f51`), post-#318 (`2026-12-13-95e5d5f`), and `0.5.0` (`2026-12-14-faa130c`: SF 100 12c `29.93 s` plans / `32.08 s` SQL vs Polars `56.30 s`, DuckDB `69.95 s`, DataFusion `190.53 s`, chDB `385.07 s`). |
| `clickbench/` | ClickBench partitioned-100 (`99,997,497` rows, 43/43 unmodified SQL queries verified against DuckDB) sweeps on all three machines (`epyc-7763/` at 64, 32, 16, 8 cores; `m5max/` at 18, 8 threads; `ryzen-ai-9-hx-370/` at 12, 8 cores): baselines (`2026-12-13-f263f51`, `2026-12-13-chdb-4.5.1`), post-#318 (`2026-12-13-95e5d5f`), and `0.5.0` (`2026-12-14-faa130c`: `9.64 s` on EPYC 64c, `8.24 s` on M5 Max 18t, `25.95 s` on Ryzen AI 9 12c; paired 8–64 core Parquet vs. Vortex under `epyc-7763/2026-12-14-faa130c-formats/`: `9.59 s` Parquet vs. `9.68 s` Vortex at 64c). |

Directories from 2026-12-22 on have one layout:
`<benchmark>/<machine>/<date>-<engines>/<files>/round-<n>/`. `v1` are the published
files. `v2` are the same rows, rewritten by DuckDB with Parquet V2 encodings
(`benchmarks/prepare_parquet.py`). Every engine gets two rounds or more.

| Directory | What it holds |
| --- | --- |
| `*/epyc-7763/2026-12-22-duckdb-2.0.1/` | DuckDB 2.0.1 on one socket of the server at 64, 32, 16 and 8 threads: TPC-H SF 100 and ClickBench on both sets of files, with `parquet_metadata_cache = true` in two rounds that agree within 1.5%, and with defaults on `v1`. `clickbench/.../duckdb-v1/` is a control: V1 files that DuckDB wrote. `round-1-8t` belongs to `round-1`. `clients/` holds the same queries through DuckDB's own client, which took between 2.3% less and 0.5% more time than our script. |
| `*/ryzen-ai-9-hx-370/2026-12-22-duckdb-2.0.1/` | DuckDB 2.0.1 with `parquet_metadata_cache = true` on the mini-PC at 12 and 8 threads: TPC-H SF 1, 10 and 100, and ClickBench, on both sets of files. No run read more than 1.4 GB from disk, and none spilled. |
| `tpch/m5max/2026-12-22-{duckdb-2.0.1,chdb-4.5.1,polars-2.2.0}/` | TPC-H SF 1, 10 and 100 on the laptop at 18 and 8 threads, two rounds: DuckDB with `parquet_metadata_cache = true` on both sets of files, chDB without remembered join sizes and Polars on `v1`. Not published. A system service of macOS used about one core beside many of these runs. The two rounds agree within 4%, but not DuckDB's at SF 10, which differ by up to 16%. Their third round is in 2026-12-23. |
| `*/m5max/2026-12-23-<engine>/` | One night on the laptop at 18 and 8 threads, with the lid closed and on mains power. TPC-H SF 100, 10 and 1, and ClickBench: ClickHouse 26.12.2, DataFusion 56.0.0 and Quixote 0.5.1 (SQL and plans), and more rounds of DuckDB, chDB and Polars. Use only these rounds at SF 100, not those of 2026-12-22. At SF 100 and on ClickBench the rounds agree within 4.2%, except for three cases on `v1` at 18 threads: DuckDB (23.08 to 27.34 s) and Polars (21.95 to 24.22 s) at SF 100, and DuckDB on ClickBench (10.11 to 10.76 s). At SF 10 and SF 1, rounds that differ by more than 5% have a third one. |
| `tpch/m5max/2026-12-23-control-pass/` | The same night, SF 100 at 18 threads: DuckDB before and after every other engine, because the laptop itself had become slower and faster during the night. A single total at 18 threads is good to about 10%. The number in a directory's name is its place in the order. |
| `*/m5max/2026-12-23-defaults/` | DataFusion, chDB, DuckDB and Quixote SQL with the settings that they have when nobody changes them, one round. |

A `suite.json` without `cpu_clock_ranges_mhz` names only the governor of the machine's clock. These
are the other settings, read on 2026-12-23. The server was not restarted since 2026-12-11,
nor the mini-PC since 2026-12-13:

| Machine | Driver | Governor | Clock |
| --- | --- | --- | --- |
| `epyc-7763` | `acpi-cpufreq` | `schedutil` | 1.5 to 3.53 GHz with boost |
| `ryzen-ai-9-hx-370` | `amd-pstate-epp` | `powersave`, preference `balance_performance` | from 0.6 GHz up to 5.16 GHz on four cores and 3.29 GHz on eight |
| `m5max` | macOS | power mode 2 | not readable without administrator rights |

`investigations/` holds measurements that answer a question, with a README of
their own. The first is `2026-12-22-how-we-measure/`: what moves these numbers
besides the engine. `2026-12-22-clickhouse-remembered-sizes/`
shows why an engine that learns from earlier runs can be slower the second time.

`sweep/` and `rerun/` are history, not publishable results. They were
recorded before the suite measured what other processes used during a run and
before it hashed its reports, so the chart script refuses to publish them. It
still draws them for local viewing.

The sweep ran at commit `3f225ef`, whose engine source is identical to `main`
at `7e6b70b`.

DataFusion has no result at 2 cores or 1 core in these sweeps. Its Q18 ran for
more than three hours at 2 cores without finishing, against 39 seconds at 4
cores, and we stopped it. A second attempt at Q18 alone, limited to 20
minutes, also did not finish. The 1-core run was not attempted.

## Adding results

Run `benchmarks/tpch/suite.py` from a clean checkout of the commit you want to
measure, with `--max-background-cpus` so `suite.json` shows the machine was
quiet. Copy its whole output directory under `tpch/` and commit it here. Do
not edit a result file: the chart script checks each report against the hash
the suite recorded.
