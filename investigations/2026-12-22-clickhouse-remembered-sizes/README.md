# Why ClickHouse runs TPC-H Q9 slower the second time

We run each query once before we time it, so that every engine starts warm.
`clickhouse-local` 26.11.1 then ran Q9 of TPC-H SF 100 with another plan than the
first time, and on a laptop that plan took twelve times as long. We wanted to know why.

**ClickHouse 26.12.2 no longer shows this.** The later runs of Q9 now take 2.0 s with the
remembered sizes and 2.2 s without (64 threads on the server below), where 26.11.1 took
6.7 s and 4.1 s. On a mini-PC with 28 GB they take 21 to 25 s, down from 136 to 142 s.
Over all 22 queries the remembered sizes now help: 30.1 s, against 31.5 s without. So we
run 26.12.2 with its defaults. The measurements are in `26.12.2/`. Everything below is
about 26.11.1.

**chDB 4.5.1 contains 26.11.1, and we run it with its defaults, too.** A single query can
become slower, but all of TPC-H SF 100 becomes faster on two of three machines. Two rounds
each: 53.1 s against 56.0 s on the server, 383 s against 410 s on the mini-PC. On the laptop
it is 55.4 s (one round) against 54.5 s.

## What we saw

Q9 three times in one process, 18 threads, defaults except that the query condition
cache is off:

| | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: |
| Laptop, Apple M5 Max, 128 GB | 7.5 s | 93.4 s | 88.0 s |
| Server, one AMD EPYC 7763 socket | 12.1 s | 15.3 s | 16.9 s |

## What happens

ClickHouse remembers how large the hash tables of a join became
(`collect_hash_table_stats_during_joins`) and uses those sizes to order the joins of
the next run (`use_hash_table_stats_for_join_reordering`). Both are on by default.

1. In run 1 it has no sizes and joins in the order of the query: `supplier`, `nation`,
   `lineitem`, `orders`, `partsupp`, `part`. The table for `part` is built first, and a
   runtime filter made from it reaches the scan of `partsupp`. So the table for
   `partsupp` holds 16.3 million of its 80 million rows. ClickHouse remembers
   16,299,996.
2. In run 2 it plans with that number and joins `supplier` and `partsupp` first. This
   time the table for `partsupp` is built before the filter from `part` exists, and all
   80 million rows go in, about 30 GB.
3. On the server that fits, and the run is a little slower. On the laptop a join may
   use half of the memory that ClickHouse sees as available, 56.6 GiB, and it starts to
   move data to disk at half of that. The rest of the query waits for the disk.

`clickhouse-q9-plans.txt` has both plans, and the two `.log` files the lines of
ClickHouse's own trace that show sizes, limits and the switch to disk.

## With and without remembered sizes

Server, 64 threads, median of three later runs, one process per query, published (V1)
files. The queries that are not listed do not join, or we have not measured them:

| Query | First run | Later runs, defaults | Later runs, sizes not reused |
| --- | ---: | ---: | ---: |
| Q2 | 0.89 s | 0.30 s | 0.74 s |
| Q3 | 1.95 s | 1.27 s | 1.25 s |
| Q5 | 7.57 s | 7.24 s | 7.19 s |
| Q7 | 1.90 s | 1.18 s | 1.19 s |
| Q8 | 1.55 s | 1.07 s | 1.07 s |
| Q9 | 4.94 s | 6.66 s | 4.07 s |
| Q10 | 1.63 s | 1.15 s | 1.18 s |
| Q11 | 0.83 s | 0.67 s | 0.67 s |
| Q17 | 1.83 s | 0.84 s | 1.64 s |

The sizes help Q2 and Q17 a lot, and these nine queries together take 20.4 s with them
and 19.0 s without. The V2 files show the same (`clickhouse-setups-64-threads.jsonl`).
"no spill" in that file is a third setup, `max_bytes_ratio_before_external_join = 0`.

chDB 4.5.1 contains the same code and does the same (`chdb-64-threads.txt`).

## What we do with it

We compare engines on repeated queries. An engine may keep file metadata between them,
but nothing it learned by running the query. So ClickHouse and chDB run with
`use_hash_table_stats_for_join_reordering = 0`, and the defaults have a row of their
own. Whoever runs a query once in a process sees neither.

If we read the trace wrongly, or if there is a better setting for this, please tell us.
