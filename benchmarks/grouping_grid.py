"""Compare two versions of Quixote where a grouping decides whether its threads share partitions.

Run this for every change to that rule (GroupCensus, TablePays and PartitionLimit in the engine), against the last release
too. A version that won everywhere else has taken twice the time and three times the memory in one of these cases, see #1232.

    uv pip install --target old quixote-engine==0.7.1 pyarrow
    uv pip install --target new dist/quixote_engine-*.whl pyarrow
    uv run --no-sync python benchmarks/grouping_grid.py old new --threads 12 32

Look at the peak and at the runs with partitions, not only at the time. Below 81,920 passing rows for each thread the rule
does nothing, so 32 threads need all of the 50 million rows. The limits follow the caches, so another machine can decide
otherwise.
"""
import argparse
import json
import random
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROWS, GROUP = 50_000_000, 250_000  # A row group of the files.
WHERE = {'first': lambda g, n, step: g < n // step, 'last': lambda g, n, step: g >= n - n // step,
         'spread': lambda g, n, step: g % step == step - 1}
# Which rows pass, one of how many, and what tells it: every row is tested in memory, a file has dictionaries or statistics.
CASES = [(where, step, by, keys) for step in (10, 100) for where in WHERE for by in ('memory', 'dictionary', 'statistics')
         for keys in ('unique', 'runs') if step == 10 or by == 'dictionary'] + [('all', 1, 'memory', k) for k in ('unique', 'runs')]


def write(path, where, step):
    """Rows that pass have x = 51 or 53, the others even numbers up to 198, so only a dictionary rules out a row group. `p` is
    0 or 1 in a whole row group. A unique key comes once; one of a run in ten rows, and in four runs."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    groups, done = ROWS // GROUP, 0
    runs = max(1, ROWS // step // 40)
    zeros = pa.array([0] * GROUP, pa.int64())
    even = pc.multiply(pc.floor(pc.multiply(pc.random(GROUP, initializer=1), 100.0)).cast(pa.int64()), 2)
    other = pa.table({'x': even, 'p': zeros, 'unique': zeros, 'runs': zeros})
    with pq.ParquetWriter(path, other.schema, use_dictionary=['x', 'p']) as writer:
        for g in range(groups):
            if step > 1 and not WHERE[where](g, groups, step):
                writer.write_table(other, row_group_size=GROUP)
                continue
            row = pa.array(range(done, done + GROUP))
            run = pc.multiply(pc.divide(row, 10), 7919)
            run = pc.subtract(run, pc.multiply(pc.divide(run, runs), runs))
            x = pc.add(pc.multiply(pc.bit_wise_and(row, 1), 2), 51)
            writer.write_table(pa.table({'x': x, 'p': pc.add(zeros, 1), 'unique': pc.multiply(pc.bit_wise_xor(row, 0x2AAAAA), 1000003),
                                         'runs': pc.multiply(run, 1000003)}), row_group_size=GROUP)
            done += GROUP


def measure(package, path, by, keys, threads):
    # An editable install of this checkout would come before the folder.
    sys.meta_path = [f for f in sys.meta_path if 'editable' not in type(f).__module__]
    sys.path.insert(0, package)
    import pyarrow.parquet as pq
    import quixote
    assert Path(quixote.__file__).is_relative_to(Path(package).resolve()), quixote.__file__
    condition = 'p = 1' if by == 'statistics' else 'x IN (51, 53)'
    sql = f'SELECT {keys} AS k, count(*) AS n FROM t WHERE {condition} GROUP BY 1 ORDER BY n DESC, k LIMIT 10'
    if path.endswith('all1.parquet'):
        sql = sql.replace(f'WHERE {condition} ', '')
    with quixote.Runtime(cpu_threads=threads) as runtime, quixote.Session(runtime) as session:
        session.register('t', pq.read_table(path, columns=['x', keys]).combine_chunks() if by == 'memory' else path)
        times = []
        for _ in range(8):
            began = time.perf_counter()
            session.sql(sql).collect()
            times.append((time.perf_counter() - began) * 1e3)
        peak = runtime.stats()['peak_working_bytes'] / 1e6
        profiles = [session.sql(sql).collect(profile=True).profile for _ in range(3)]
    shared = sum(any(span['name'] == 'GroupBy.RadixBuild' for span in p.spans) for p in profiles)
    print(json.dumps([statistics.median(times[1:]), peak, shared]))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('old')
    parser.add_argument('new')
    parser.add_argument('--threads', type=int, nargs='+', default=[12, 32])
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--only', default='', help='cases whose name has this text, such as "last 1/10 memory"')
    args = parser.parse_args()
    sys.path.append(args.old)  # It has a PyArrow to write the tables with, if this environment has none.
    # The table pads the names, and somebody may copy one from there.
    wanted = ' '.join(args.only.split())
    cases = [case for case in CASES if wanted in '{} 1/{} {} {}'.format(*case)]
    if not cases:
        parser.error(f'no case has {wanted!r} in its name')
    with tempfile.TemporaryDirectory(prefix='grouping-grid-') as folder:
        for threads in args.threads:
            for where, step, by, keys in cases:
                name = f'{where:6} 1/{step:<3} {by:10} {keys:6}'
                path = Path(folder) / f'{where}{step}.parquet'
                if not path.exists():
                    write(path, where, step)
                runs = [[], []]
                for _ in range(args.rounds):
                    for which in random.sample(range(2), 2):  # The order alone can make 10 %.
                        package = (args.old, args.new)[which]
                        command = [sys.executable, __file__, 'measure', package, path, by, keys, threads]
                        done = subprocess.run([str(c) for c in command], capture_output=True, text=True, check=False)
                        if done.returncode:
                            raise SystemExit(done.stderr)
                        runs[which].append(json.loads(done.stdout))
                (old, old_peak, old_shared), (new, new_peak, new_shared) = (
                    [statistics.median(r[0] for r in v), statistics.median(r[1] for r in v), sum(r[2] for r in v)] for v in runs)
                mark = '  <--' if new > 1.15 * old or new_peak > 1.3 * old_peak + 5 else ''
                print(f'{threads:3} threads  {name}  {old:6.1f} -> {new:6.1f} ms  {old_peak:5.0f} -> {new_peak:5.0f} MB  '
                      f'partitions {old_shared} -> {new_shared} of {3 * args.rounds}{mark}', flush=True)


if __name__ == '__main__':
    if sys.argv[1:2] == ['measure']:
        measure(*sys.argv[2:6], int(sys.argv[6]))
    else:
        main()
