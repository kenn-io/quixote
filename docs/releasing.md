---
type: Guide
title: "Alpha release preparation"
description: "Prepare and qualify source, wheel and SDK release artifacts."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-16T14:29:54Z" }
---

# Alpha release preparation

The release deliverable is one source distribution, twelve tested wheels, relocated
Linux and macOS C++ SDKs, and a user guide built from that source. The current development version
is not the final alpha. Candidate generation does not authorize publication.
Write the release's section of [the changelog](user/changelog.md) from the
changes merged since the last release, as part of preparing it.
See [the roadmap](roadmap.md) for the remaining work and
[development](development.md) for the build toolchain and qualification commands.

## Candidate identity

Before freezing an alpha, record these decisions in its release receipt:

| Field | Required value/evidence |
| --- | --- |
| Distribution | `quixote-engine` for the local candidate |
| Python import | `quixote`; incompatible with the unrelated Quixote web framework |
| Python release version | `0.5.1`; package metadata and native `__version__` agree |
| CMake version | Numeric release base agrees with Python (`0.5.1` here; `0.1.0` for `0.1.0a1`) |
| Source identity | Source archive filename and SHA256; Git revision and any patch identity |
| Toolchain | Compiler, standard library, SDK, CMake/Ninja, uv, lockfile and build flags |
| Platforms | CPython 3.11–3.14; Linux x86-64 manylinux 2.28; macOS arm64 target 15; Windows x86-64 |
| Actual execution | Name the OS/runtime used; a deployment target is not an OS execution result |

Do not change identity after qualification and keep using the old receipts.
Name changes also reach the installed-wheel metadata lookup in
`tests/wheel/run.py`, metadata tests, lockfile, installation examples and source/
wheel filenames. Keep the C++ namespace, CMake package and Python import separate
from the PyPI distribution name. Use the existing wheel manifest checker for
artifact metadata; do not hand-edit wheel filenames or deployment tags.

## Build and qualification

1. Run the storage check and locked release-tool tests described in
   [development](development.md). Build one source distribution with `uv build
   --sdist`. Save it before dispatching host builds. Preserve this exact archive
   for both hosts; rebuilding the source separately is a different input.
2. Extract the archive under the owning build directory. Build the Zensical site
   from that directory so included snippets come from the archive. Build/install
   its native SDK with Parquet enabled and consume the installed prefix from a
   separate application directory. Move the prefix before configuring the
   application. Run `examples/cpp` and retain the literal `total=36 rows=3`
   result. Reuse `scripts/qualify_install.py` for the full installed/native/C
   callback, typed exception and consumer gates.
3. Run `.github/workflows/wheels.yml` and `docs.yml` after an authorized remote
   update. The wheel workflow strict-builds the guide from the common sdist,
   then qualifies standalone native SDKs on Linux and Apple, including relocated
   CMake consumers. Its source job runs Zensical inside the extracted archive so
   quickstart snippets also come from that source. Retain `quixote-release-docs`,
   both `quixote-sdk-*` artifacts, the source, wheels and validated manifest
   before their seven-day expiry. The separate docs workflow is a checkout
   preview; its `quixote-user-docs` artifact does not replace the release guide.
   SDK artifacts contain installed
   prefixes, test capsules/results, logs and build flags, not complete build trees.
   Record completed run identities and actual results. A lint check or a replay
   of previous wheels does not qualify those workflows.
4. Every repaired wheel runs the bare standalone Parquet check before installing
   optional consumers, then the complete installed runtime suite and
   `examples/getting_started.py`. Keep module hashes, loaded-library mappings,
   JUnit and build flags. A source/editable import fails qualification.
   Retain JUnit and actual CMake/Ninja files for every cell; structured counts
   in a build log do not replace them. The runner captures pre-repair wheels,
   tested wheels/modules and reports under each host's `evidence/` directory;
   Linux bind-mounts that directory through container teardown. Failure images
   remain there. After the complete host run passes, verified duplicate images
   retire against the canonical repaired wheels; reports and recovery references
   remain. Metadata updates use atomic replacement because container-created
   receipts can be owned by root. That path is qualified with both successful
   cells and real runtime/repair failures.
5. Download all artifacts from one completed wheel run and assemble a new
   candidate directory:

   ```sh
   gh run download <run-id> --dir build/release/artifacts
   uv run --no-sync python scripts/release_bundle.py \
     --artifacts build/release/artifacts --output build/release/candidate \
     --revision <source-revision> \
     --run-url https://github.com/<owner>/<repo>/actions/runs/<run-id>
   ```

   Replace the placeholders with the producer's actual run and revision. Reuse
   the same command locally and in CI. It validates all twelve wheels against the
   source and execution receipts, verifies native capsules and installed SDK
   inventories, and preserves SDKs, guide, runnable examples, notices and checksums.
   Existing output is never replaced; failed assembly leaves no candidate directory. Preserve failed
   inputs rather than editing receipts. CI uploads `quixote-alpha-candidate`
   alongside the separate producer artifacts and wheel manifest.

   SDK producers record `installed-<preset>.json` immediately after installation,
   before moving the prefix. Assembly requires the Parquet SDK inventory and
   compares every installed file and hash before copying. Missing or changed
   libraries/headers fail assembly. Older SDK artifacts without this receipt
   need a new producer run; do not generate receipts from downloaded SDKs.
6. Complete the roadmap's final native/sanitizer, installed SDK, cancellation,
   write-cleanup, retained-output and exact-Q6 gates on Linux and Apple. Use the
   bounded CTest runner for sanitizer suites. Review changed engine paths against
   their performance controls; document remaining original Acero/writer targets
   independently from alpha usability.
7. Freeze and verify exact required images, source, flags, manifests and raw
   results. Remove temporary environments, build intermediates and duplicate
   SDK/transport restores. Retain the active cache and the canonical capsules.

The wheel collector validates the wheel cohort. It does not replace SDK,
sanitizer, performance, docs or publication review. Any unrun gate stays unrun in
the release receipt.

## Reviewable handoff

Download `quixote-alpha-candidate` from a successful Wheel candidates run. Its
README contains index-free wheel installation, both Python examples, exact Q6,
a relocated C++ SDK example and a local guide command. `qualification.json`
identifies the source and producer run; `wheel-manifest.json` connects all cells
to their executed modules. `SHA256SUMS` covers every supplied file.

Retain the original cohort unchanged. Reassemble from the exact producer inputs;
do not relabel a previous source or binary as newly qualified. The November 11
local C71/C72 kit remains historical evidence with its original source scope.
The ledger records the current hosted cohort and handoff rehearsal. Merging
source changes does not itself approve a release or publish a package.

Review the advertised workflows against these installed checks before handoff.
Use the candidate's own sources and receipts; finding a test in the checkout
does not establish that it ran against an installed artifact.

| Public workflow | Behavioral checks |
| --- | --- |
| Schema inspection, typing, nullable expressions | `tests/python/test_inspection.py`, `test_boolean.py`, `test_expression_ops.py`; `tests/typing/usage.py` and negative cases in `tests/tools/test_typing.py` |
| Aggregation followed by filter/project/limit | `tests/python/test_stages.py`, `test_limit.py`; installed `tests/consumer/query.cc` |
| Arrow interchange and independent result lifetimes | `tests/python/test_capsules.py`, `test_lifecycle.py`; installed `tests/consumer/interchange_consumer.cc` and optional `arrow_query.cc` |
| Retained streams beyond budgets, failures and interruption | `tests/python/test_parallel.py`, `test_errors.py`, `test_cancellation.py`, `test_parquet.py`; native lifecycle/runtime tests |
| Parquet read/query/write and exact Q6 | `tests/python/test_parquet_write.py`, installed `tests/consumer/parquet.cc`, actual `examples/tpch/q6.py` |
| Ordinary Python/C++ installation | `examples/getting_started.py`, `examples/cpp`; bare repaired-wheel checks and relocated CMake consumers |

Compare the public headers, Python exports/stubs and six user pages while
reviewing those workflows. In particular, distinguish in-memory boolean support
from unsupported selected Parquet booleans, and ordinary C interchange from the
optional official Arrow adapter. A supported-workflow audit does not replace
the final branch review or the retained performance gates.

The candidate handoff contains the source/wheel/SDK checksums, verified manifest,
workflow run identities, platform execution matrix, user-guide artifact, both
quickstart results, exact Q6 result, notices and known limits. Include a short
release section in the changelog describing the supported scope and the
experimental API. Identify any missing gate explicitly.

## PyPI Trusted Publishing

`.github/workflows/publish.yml` publishes the verified sdist and twelve wheels
from the `quixote-alpha-candidate` bundle via PyPI OIDC Trusted Publishing
(`id-token: write`) in the `pypi` GitHub environment. Before cutting the first
release, a maintainer registers a pending publisher on PyPI with:

- PyPI project name: `quixote-engine`
- Owner: `kenn-io`
- Repository name: `quixote`
- Workflow name: `publish.yml`
- Environment name: `pypi`

A pending publisher does **not** reserve the project name. See PyPI's
[new-project instructions](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)
and [publisher fields](https://docs.pypi.org/trusted-publishers/adding-a-publisher/).

Keep publication separate from candidate generation: the upload job consumes the
checksum-verified artifacts produced by `.github/workflows/wheels.yml` rather
than rebuilding them, and `scripts/stage_pypi_dist.py` rejects tag, revision,
manifest, or checksum mismatches before upload. Confirm project ownership,
destination, release version and artifact inventory before tagging `v<version>`.
Creating publishers/environments, changing repository visibility, tags, pushes
and uploads require explicit authorization. After an actual publication, install
from PyPI in a clean uv environment and run the quickstart before announcing it
as available.
