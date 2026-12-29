# Vortex fixtures

These files are written by Vortex's own Python package (`vortex-data` 0.93.0,
the release Quixote pins), not by Quixote's writer. A reader and writer that
share a mistake cannot validate each other, so `vortex_wrapper_test` reads them.

- `upstream_sample.vortex`: 1,000 rows. `id` int64 0..999; `name` UTF-8, one of
  seven colors by `id % 7`, null when `id % 10 == 0`; `price` float64 `id * 0.5`;
  `day` date32 from 2020-01-01.
- `upstream_fixed_size_list.vortex`: 10 rows. `id` int64 0..9; `pair` a
  fixed-size list of the two int32 values `id` and `-id`. Scans return it as a list.
- `upstream_unsupported.vortex`: 10 rows with a decimal256 column `wide`.
  Quixote has no such type, so scans must fail at planning and name the column.

Regenerate from the repository root:

```sh
uv run --no-project --with vortex-data==0.93.0 --with pyarrow \
  python -I tests/fixtures/vortex/generate_upstream.py tests/fixtures/vortex
```
