---
type: Reference
title: "Maintainer research and release qualification"
description: "Rules for timing builds, keeping evidence, and qualifying releases on dedicated hosts."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T11:24:06Z" }
---

# Maintainer research and release qualification

These rules apply to maintainer release qualification and long-running research
studies on dedicated hosts. Outside contributors opening feature or fix PRs
only need [AGENTS.md](../AGENTS.md).

- Use fresh regular-file copies at a fixed launch path for timing. Preserve
  exact binaries and hashes. Preserve executable permissions when copying a
  control; a matching byte hash alone does not make it runnable.
  Never build, profile or transfer during unprofiled
  measurements. Native timings use -O2, as the package for Linux on x86-64
  does. Those for ARM and macOS have -O3, so tests of them do not prove Python speed.
- Keep both original and matched Acero/page controls. Do not substitute a slower
  relinked control. Preserve original Q512/R1024 retained-result boundary cases;
  Q511 and varied arrivals are diagnostics, not replacement gates.
  Verify actual Parquet page encodings before labeling benchmark controls.
- Do not integrate staged scheduler, working-grant, input-view, selected-add,
  mask or completion changes merely because a later diagnostic reverses a loss.
  Consult the research index and requalify the complete candidate.
- Treat any intermittent Acero-control crash as unresolved unless root-caused;
  later passing probes do not establish a fix.
- Installed-package qualification must verify actual loaded TBB/Arrow libraries.
  Wheel runners must capture actual XML, build flags and failed images outside
  disposable containers before teardown. Retire duplicate passing images only
  after the complete host set passes and its canonical payloads verify. Update
  container-owned receipts by atomic replacement in the host-writable directory.
  On macOS pass DYLD variables through uv's env-file; retain private codec
  force-loading and the dynamically loaded exception catch checks.
  Keep loader diagnostics in check phases with explicit output contracts.
  Timing validation requires quiet stderr and rejects expected dyld logging.
- Keep RTTI enabled in optional LLVM C++ adapters and their LLVM dependency.
  On Apple, test a host's standard exception catch after real JIT compilation;
  engine-specific catches alone missed the no-RTTI adapter's exception failure.
- Sanitizer sidecars must use the qualified sanitizer compiler, runtime and
  instrumented archives together. Keep the native and sanitizer toolchains
  separate; a partially instrumented Apple sidecar failed in unchanged footer code.
- Give object-inspection commands an explicit disposable output: `objcopy
  --dump-section` can rewrite its input if no output object is named.
- Retain raw commands, source revisions, measured binaries, inputs, failures and
  manifests in one verified compressed evidence bundle. Do not archive rebuildable
  build intermediates or whole virtual environments. The shared runner rejects
  directory captures containing CMake/Ninja build markers or `pyvenv.cfg`;
  select required build flags and images explicitly. After freezing, remove
  duplicate unpacked build output and transport archives. Generated environments and compiler
  intermediates are disposable; preserve source, frozen evidence and active
  toolchains. Keeping evidence does not require keeping runnable historical builds.
- Frozen research artifacts may share hardlinks after byte-for-byte
  deduplication. Never edit or relink them in place; restore or copy them into
  the active workspace first. Content hashes and executable permissions remain
  authoritative; frozen-file modification times may have been consolidated.
- After installed-package evidence is frozen and verified, remove the experiment's
  temporary SDK build trees and environments. Keep its active native/sanitizer
  configurations and the shared ccache; SDKs and wheels recover from the capsule.
- Use `scripts/experiment.py` and readable TOML recipes for new research drivers;
  see `docs/experiments.md`. Keep host paths in ignored local configuration.
  Start caller/collection latency investigations with query-only traces. Capture
  full task events only when the unresolved question needs them: the writer
  study measured substantial observer overhead and much larger evidence files.
  Retain an unrecorded control and compare phases of the same slow caller.
  Use `qualify` when a recipe needs build followed by check; the runner waits
  for a successful build before starting checks. A yielded build handle is
  still live and cannot justify a separate qualification or timing claim.
  Use the same `--paths` build directory for measurement and archive commands;
  its workspace lock prevents runner-owned maintenance from overlapping timing.
  Confirm direct build, profiler and transfer handles have actually finished
  before measuring; a polling timeout does not establish completion.
  Write diagnostic C++ as source files, rather than generating it inside Python
  drivers. Extend the shared runner when an actual experiment needs more support.
  Reuse `scripts/cpu_profile.py` for exported macOS CPU samples and `pprof` for
  Linux profiles; keep reusable analysis out of local throwaway drivers.
- Sync remote research tools as a complete source bundle. Select managed files
  from scripts, tool/Python tests and experiment sources with `git ls-files`,
  then use the shared freeze/restore commands. Include imported case files and
  helper modules in the same bundle. Keep generated caches, environments and
  builds out. Run tool checks through a recipe with the host configuration so
  child commands inherit the qualified PATH.
  For a stdlib-only tools bundle, run
  `uv run --no-project --python <interpreter> python ...`
  with the qualified interpreter to avoid creating another bundle environment.
- Stage transferred capsules in an experiment-named directory. The shared
  workspace can contain unrelated capsules with the same basename; retire only
  exact task-owned paths after verifying their canonical copies.

## Formal acceptance series

This is the bar for replacing a part of the engine, such as the scheduler or the
lookup of groups, and for a claim about the engine as a whole. Pull requests for a
single change compare medians of several rounds in turns and do not need it.

- Run two series in different orders, each of seven blocks. A block runs the
  candidate and every control once.
- The candidate wins at least six of the seven pairs in each series, and its median
  reaches the target against each control. The first engine had to give 20% more
  throughput, or half of the peak memory with throughput within 5%.
- The controls are stock Acero and our page source inside Acero for Parquet, and
  Acero's own source, filter, project and table for data in memory. Give all of them
  the same cores, work, allocator and result.
- Include single and concurrent queries, and the p99 of short queries, both from
  their planned start and from their real one.
- Look into every loss above 5% in CPU time or p99 that repeats, before you accept a
  gain elsewhere.
- Bytes that move from working memory to held results are not saved.
