# Grouping index screen

Build `group_index_probe` explicitly in the existing native build. It uses only
the public C++ query and Arrow C Data APIs, so the same frontend can link to
the original linear index, scalar fingerprint index and native fingerprint
index without private-layout differences. Keep each exact linked image, flags,
source revision and input hashes before rebuilding that configuration.

The current engine uses the original linear lookup. The fingerprint index is
test-only. `screen.toml` describes the frozen four-version experiment, so its
`probe` must select the preserved home-probe image, not a fresh default build.
For the Acero integration screen, use `acero.toml`. Set `control` to the
original engine probe and `probe` to the Acero candidate. Keep the original
control from the previous screen. For a new matched pair, build the control
with `-DQUIXOTE_EXPERIMENTAL_ACERO_GROUPING=OFF` and save its probe before
configuring the same build with the option enabled.

To build and qualify the Acero candidate in an existing development build:

```sh
uv run --no-sync python scripts/workspace.py check
cmake -S . -B build/dev -DQUIXOTE_EXPERIMENTAL_ACERO_GROUPING=ON
cmake --build build/dev --target group_index_probe grouping_test swiss_table_test
ctest --test-dir build/dev --no-tests=error --output-on-failure -R '^(grouping|swiss_table)$'
```

Save the candidate probe, check both probes with `check.toml`, and record both
engine revisions and build flags. After the experiment, reconfigure the reused
build with `-DQUIXOTE_EXPERIMENTAL_ACERO_GROUPING=OFF` before building a
production SDK or Python extension.

The CLI accepts `ROWS CARDINALITY WORKERS ITERATIONS SHAPE`. Shapes are uniform,
skew, nulls, tuple and nullable-tuple. It constructs borrowed Arrow input in 32K
batches, then times complete `GroupBy(...).Collect()` calls, including context
merge and output materialization. Validate every group's key, sum and count
against an independent ordered map outside timing. Fixture construction, a
validated warmup and validation are excluded. This is not a peak-memory probe.

Set `repo`, `work`, `build_directory`, and `probe` in an ignored paths TOML.
`work` contains `group-original/group_index_probe` and
`group-fingerprint-scalar/group_index_probe`; `group-native/group_index_probe`
keeps the initial SIMD index, and `probe` points to the home-probe candidate.
Run `scripts/experiment.py check` with `check.toml` for all four images. Use
`run` with `screen.toml` after all builds/transfers finish, then `report` to
compare both fingerprint variants with the original. Select `--baseline scalar`
to compare against the scalar fingerprint reference, or `--baseline initial`
to compare home probing with the initial SIMD table. Keep the fixed launch path and randomized
seven-block order on each host. Use uv for all runner commands.

This isolates the grouping-index change in owning-engine queries. It does not
qualify the original Acero/page comparisons, Parquet performance, concurrent
query latency or end-to-end Q1. Keep adverse results and inspect native objects
before making a claim about SIMD or throughput.
