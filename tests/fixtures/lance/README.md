# Lance fixtures

These tables are written by Lance's own writer (16.0.0-rc.3, which writes the same
files as the version that Quixote pins), through `rust/quixote_lance/examples/write_fixtures.rs`.
`lance_scan_test` reads them. A table is a directory. Its files have random names.

- `history-2.2.lance` and `history-2.3.lance`: the same table in two file formats,
  with four versions. Every value follows from `id`:
  - `k` int32, `id * 7919 % 1000`, null when `id % 13 == 0`
  - `name` string, `name ` and `id % 700`, null when `id % 11 == 0`
  - `price` decimal(12, 2), `id / 4 - 10`
  - `day` date32, 20,000 days after 1970-01-01 and one more for each ten ids
  - `v` a vector of four float32, `[id, null, -id, 0.5]`, null when `id % 17 == 0`
  - `tags` a list of `id % 4` int32 values from `id` on, null when `id % 7 == 0`
  - `note` string, `old ` or `new ` and `id`

  | Version | Rows |
  | --- | --- |
  | 1 | ids 0 to 899 in three fragments |
  | 2 | without `id % 10 == 3`, the second fragment, and the rows 50 to 109 of the third |
  | 3 | and the ids 900 to 1049 |
  | 4 | and `note` starts with `new` instead of `old`, in files of its own |

- `unsupported.lance`: 10 rows with an int64 column `id`, and beside it a decimal256
  (`wide`) and a blob (`picture`), which Quixote refuses, and a duration (`lasted`).
- `empty.lance`: the columns of the first table and no rows.

Write them again into an empty directory, from `rust/quixote_lance`:

```sh
cargo run --release --locked --example write_fixtures ../../tests/fixtures/lance
```
