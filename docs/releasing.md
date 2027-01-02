---
type: Guide
title: "Alpha release preparation"
description: "Prepare, qualify, assemble, and publish source, wheel, and C++ SDK release artifacts."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T14:08:08Z" }
---

# Alpha release preparation

A release delivers one source distribution, twenty tested wheels, relocated
Linux and macOS C++ SDKs, and a user guide built from that source. The current
development version is not the final alpha, and building candidates does not
authorize publication. Write the release's section of [the
changelog](user/changelog.md) from the changes merged since the last release as
part of preparing it. In the same change, name the new release and its Python
versions in `README.md`, `docs/user/index.md` and `docs/user/installation.md`,
and remove the note there that the release cannot do all that the guide
describes. Put the note back with the first feature after the release. See
[development](development.md) for toolchain and qualification commands.

## Candidate identity

Before freezing an alpha, record these values in its release receipt:

| Field | Required value/evidence |
| --- | --- |
| Distribution | `quixote-engine` for the local candidate |
| Python import | `quixote`; incompatible with the unrelated Quixote web framework |
| Python release version | `0.10.1`; package metadata and native `__version__` agree |
| CMake version | Numeric release base agrees with Python (`0.10.1` here; `0.1.0` for `0.1.0a1`) |
| Source identity | Source archive filename and SHA256; Git revision and any patch identity |
| Toolchain | Compiler, standard library, SDK, CMake/Ninja, uv, lockfile and build flags |
| Platforms | CPython 3.11–3.15; Linux x86-64 and aarch64 manylinux 2.28; macOS arm64 target 15; Windows x86-64 |
| Actual execution | Name the OS/runtime used; a deployment target is not an OS execution result |

Do not change identity after qualification while keeping old receipts. Name
changes also reach the installed-wheel metadata lookup in `tests/wheel/run.py`,
metadata tests, lockfile, installation examples, and source and wheel filenames.
Keep the C++ namespace, CMake package, and Python import separate from the PyPI
distribution name. Use the existing wheel manifest checker for artifact
metadata, and do not hand-edit wheel filenames or deployment tags.

## Build and qualification

1. **Build one source distribution.** Run the storage check and locked
   release-tool tests in [development](development.md). Build one sdist with
   `uv build --sdist` and save it before dispatching host builds. Preserve this
   exact archive for both hosts, because rebuilding the source separately
   produces a different input.

2. **Qualify from the extracted archive.** Extract the archive under the owning
   build directory and build the Zensical site there so included snippets come
   from the archive. Build and install its native SDK with Parquet enabled, move
   the installed prefix, and consume it from a separate application directory.
   Run `examples/cpp` and keep the literal `total=36 rows=3` result. Reuse
   `scripts/qualify_install.py` for installed, native, C callback, typed
   exception, and consumer gates.

3. **Run hosted workflows.** Run `.github/workflows/wheels.yml` and `docs.yml`
   after an authorized remote update. The wheel workflow strict-builds the guide
   from the common sdist so quickstart snippets come from that source, then
   qualifies standalone native SDKs on Linux and Apple, including relocated
   CMake consumers.

   Retain `quixote-release-docs`, both `quixote-sdk-*` artifacts, the source,
   wheels, and validated manifest before their seven-day expiry. The separate
   docs workflow is a checkout preview, and its `quixote-user-docs` artifact
   does not replace the release guide. SDK artifacts contain the installed SDK
   with Parquet, logs, build flags, and a record of the native tests with the
   SHA-256 and size of each program that ran. They do not contain the programs.
   If a native test fails, `crash-reports-<platform>` has its program.
   Record completed run identities and actual results. A lint check or a replay
   of previous wheels does not qualify those workflows.

4. **Verify every repaired wheel.** Each wheel runs the bare standalone Parquet
   check before installing optional consumers. Then it runs the installed tests and
   the examples that `tests/wheel/run.py` lists. The wheel for the oldest Python
   runs the whole Python suite, and the others only the tests that can depend on the
   version of Python (`FULL_SUITE_ABI` and `BINDING_TESTS` in
   `scripts/wheel_manifest.py`). The manifest check refuses wheels of one platform
   that do not hold the same engine. Retain module hashes,
   loaded-library mappings, JUnit, and actual CMake and Ninja files for
   every cell. A source or editable import fails qualification, and structured
   counts in a build log do not replace those files.

   The runner captures pre-repair wheels, tested wheels and modules, and reports
   under each host's `evidence/` directory. Linux bind-mounts that directory
   through container teardown so failure images stay available. After the
   complete host run passes, verified duplicate images retire against the
   canonical repaired wheels, while reports and recovery references stay.
   Metadata updates use atomic replacement because container-created receipts
   can be owned by root. That path is qualified with both successful cells and
   real runtime and repair failures.

5. **Assemble the candidate bundle.** Download all artifacts from one completed
   wheel run and assemble a new candidate directory:

   ```sh
   gh run download <run-id> --dir build/release/artifacts
   uv run --no-sync python scripts/release_bundle.py \
     --artifacts build/release/artifacts --output build/release/candidate \
     --revision <source-revision> \
     --run-url https://github.com/<owner>/<repo>/actions/runs/<run-id>
   ```

   Replace the placeholders with the producer's actual run and revision, and
   reuse the same command locally and in CI. The script validates all twenty
   wheels against the source and execution receipts, requires the records of the
   native tests, verifies installed SDK inventories, and preserves SDKs, guide,
   runnable examples, notices, and checksums. Existing output is never replaced,
   and failed assembly leaves no candidate directory. Preserve failed inputs
   instead of editing receipts. CI uploads `quixote-release-bundle` alongside the
   separate producer artifacts and wheel manifest.

   SDK producers record `installed-<preset>.json` immediately after
   installation, before moving the prefix. Assembly requires the Parquet SDK
   inventory and checks every installed file and hash before copying. Missing or
   changed libraries or headers fail assembly. Older SDK artifacts without this
   receipt need a new producer run. Do not generate receipts from downloaded
   SDKs.

6. **Finish the remaining gates.** Complete the native,
   sanitizer, installed SDK, cancellation, write-cleanup, retained-output, and
   exact-Q6 gates on Linux and Apple, using the bounded CTest runner for
   sanitizer suites. Review changed engine paths against their performance
   controls, and document remaining original Acero and writer targets separately
   from alpha usability.

7. **Freeze evidence and clean up.** Freeze and verify required images, source,
   flags, manifests, and raw results. Remove temporary environments, build
   intermediates, and duplicate SDK or transport restores. Keep the active cache
   and canonical capsules.

The wheel collector validates the wheel cohort only. It does not replace SDK,
sanitizer, performance, docs, or publication review. Any unrun gate stays unrun
in the release receipt.

## Reviewable handoff

Download `quixote-release-bundle` from a successful Wheel candidates run. Its
README provides index-free wheel installation, both Python examples, exact Q6, a
relocated C++ SDK example, and a local guide command. `qualification.json`
identifies the source and producer run. `wheel-manifest.json` connects all cells
to their executed modules. `SHA256SUMS` covers every supplied file.

Keep the original cohort unchanged and reassemble from exact producer inputs. Do
not relabel a previous source or binary as newly qualified. The November 11
local C71/C72 kit remains historical evidence with its original source scope.
Merging source changes does not approve a release or publish a package.

Review the advertised workflows against these installed checks before handoff,
using the candidate's own sources and receipts. Finding a test in the checkout
does not establish that it ran against an installed artifact.

| Public workflow | Behavioral checks |
| --- | --- |
| Schema inspection, typing, nullable expressions | `tests/python/test_inspection.py`, `test_arrow_types.py`, `test_expression_ops.py`; `tests/typing/usage.py` and negative cases in `tests/tools/test_typing.py` |
| Aggregation followed by filter/project/limit | `tests/python/test_stages.py`, `test_limit.py`; installed `tests/consumer/query.cc` |
| Arrow interchange and independent result lifetimes | `tests/python/test_capsules.py`, `test_lifecycle.py`; installed `tests/consumer/interchange_consumer.cc` and optional `arrow_query.cc` |
| Retained streams beyond budgets, failures and interruption | `tests/python/test_parallel.py`, `test_errors.py`, `test_cancellation.py`, `test_parquet.py`; native lifecycle/runtime tests |
| Parquet read/query/write and exact Q6 | `tests/python/test_parquet_write.py`, installed `tests/consumer/parquet.cc`, actual `examples/tpch/q6.py` |
| SQL queries, scripts and files | `tests/python/test_sql_*.py`; `examples/sql.py`, `sql_asof_join.py`, `sql_parquet.py`, `sql_merge.py`, `sql_recursive.py` and `sql_window_frames.py` |
| ADBC connections, ingest, parameters and options | `tests/python/test_adbc*.py` |
| Ordinary Python/C++ installation | `examples/getting_started.py`, `examples/cpp`; bare repaired-wheel checks and relocated CMake consumers |

Compare the public headers, Python exports and stubs, and all pages of the guide
(`nav` in `zensical.toml`) while reviewing those workflows. Write a boolean column
to Parquet and read it back. Distinguish ordinary C interchange from the optional
official Arrow adapter. A supported-workflow audit does not replace the
final branch review or retained performance gates.

The candidate handoff contains source, wheel, and SDK checksums, verified
manifest, workflow run identities, platform execution matrix, user-guide
artifact, both quickstart results, exact Q6 result, notices, and known limits.
Include a short release section in the changelog describing supported scope and
the experimental API, and identify any missing gate explicitly.

## Release day

The scripts in `scripts/release/` try a release the way its users get it, and check everything around it that no workflow checks.
They need `docker`, `gh`, `readelf`, `strace` and `uv` on an x86-64 Linux machine. Only the last call in the table changes anything outside
of it. In this order no link is ever dead:

| | Step | Command |
| --- | --- | --- |
| 1 | Merge the release pull request, and nothing else into `main` until the tag is set. When all workflows are green on that commit, try its packages and check the commit. | `candidate.sh RUN`, then `github_release.sh VERSION COMMIT ENGINE` |
| 2 | The owner agrees to this commit. | |
| 3 | Set the tag `v<version>` on it and push the tag. **This starts `publish.yml`.** | |
| 4 | Try exactly the files that would be uploaded. The run takes about 40 minutes and then waits. | `publish_check.sh RUN COMMIT VERSION` |
| 5 | The owner approves the environment `pypi` in that run. **An upload cannot be taken back.** GitHub asks only if the environment has a required reviewer, so `github_release.sh` looks for one before the tag. | |
| 6 | Install the release from PyPI. | `from_pypi.sh VERSION build/release-check/SHA256SUMS-VERSION` |
| 7 | Put the website of the same commit live, as described below. | |
| 8 | Check the tag, PyPI, the website and the four programs of step 4, then publish the release on GitHub at that tag, with the programs. | `github_release.sh VERSION COMMIT ENGINE tagged`, then the same with `publish` |

`RUN` is the number of a run of `wheels.yml`, and in step 4 that of `publish.yml`. `COMMIT` and `ENGINE` have all 40 digits. `ENGINE`
is the commit that was measured and went through the whole of `scripts/qualify_install.py`; the workflows run only its native part.
After that commit, only documents, examples, tests and the version may change, and `github_release.sh` refuses anything else.

- **macOS:** with `QUIXOTE_RELEASE_MAC=<host>`, `candidate.sh` and `from_pypi.sh` also use the packages on a Mac with Apple silicon, by
  `ssh`. Without it they say that no Mac was tried. **Windows** is tried only by the workflow.
- **The program `quixote`:** the job of the wheels builds it once for each system, and runs its tests. The bundle has the four archives in
  `command/`, and `publish.yml` lets GitHub attest from which commit they come. The guide gives their addresses without a version, so
  their names stay the same in each release. Nobody signs them for macOS or Windows.
- **Counts of different values:** `distinct_counts.py OLD NEW` compares `count(DISTINCT)` with the last release over a grid of sizes, threads
  and limits. 0.10.0 had a faster way that was slower in kinds that nobody had measured. Run it before the freeze if groupings have
  changed, and name in the notes what it finds.
- **Everyday queries:** `daily_queries.py OLD NEW` beside it does the same for more than 230 kinds of groups, sorts, conditions, joins and
  windows, in 4,005 cases. Run it before each freeze, on 16 cores or more. It takes about 20 minutes, and 4 GB for its tables. It cannot
  see a loss of less than about a fifth in a single case, and not what happens with little memory or several files.
- **A release that only repairs the last one** comes from a branch of its tag, such as `release/0.10.1`, so that nothing else has to be
  tested. No workflow starts there by itself: start all five with `gh workflow run NAME --ref BRANCH`, and call `github_release.sh` with
  `QUIXOTE_RELEASE_BRANCH=<branch>`. Such runs build without a cache, so a job of the sanitizers can reach its time limit before any test
  has run. Start that job again with `gh run rerun RUN --failed`. Afterwards, bring its notes and its version to `main`.
- **Measured before the tag?** The tag builds all packages anew. `publish_check.sh RUN COMMIT VERSION EARLIER_RUN` says whether they hold the
  same code as those of a run of `wheels.yml` at the same commit. The files themselves always differ, because they have times inside.
- **What the changelog says about behavior:** `claims.py` prints what a release answers where something has changed. Run it with the last
  release and with the new wheel, and compare. Each line that differs has to be in the changelog. Add the cases of the new release first.
- **The same question in other words:** `changed_queries.py OLD NEW TABLES` asks about twenty questions in several ways each, over tables of
  TPC-H as they are, in random order, with gaps in the keys, with `DECIMAL` keys and with NULLs. It finds what is slower than in the last
  release, and ways that do not agree. Run it before each freeze. With `--parallel 3` and 24 free processors it takes two to three minutes.
- **Old numbers in the guide:** `check_site.py FOLDER --mentions <last version>` shows where the website still names the last release.
- **If a job of the publish run fails,** read why. Only a fault of the machine may be answered with `gh run rerun RUN --failed`, once, and
  then step 4 again. The tag stays where it is. Repair anything else on `main` and release it as the next version.

### Put the website live

The website does not go live by itself. It needs somebody with access to its Vercel project.

1. Build it in a clean worktree of the tagged commit, because its pages name the version. The site is then in `build/docs/site`.

   ```sh
   uv sync --frozen --only-group docs --no-install-project
   uv run --no-sync zensical build --strict
   uv run --no-sync python scripts/release/check_site.py build/docs/site
   ```

2. Deploy that folder as a preview, and look at it: the version on the front page, the changelog, the charts of the benchmarks, and a
   page of Sancho.
3. Note the address of the deployment that is live now. Then `vercel promote <address of the preview>` makes live exactly what you looked at.
4. Load the front page and `/changelog/` from another machine. New pages can answer 404 for the first seconds. The way back is
   `vercel promote` with the address that you noted.

## PyPI Trusted Publishing

`.github/workflows/publish.yml` publishes the verified sdist and twenty wheels
from `quixote-release-bundle` through PyPI OIDC Trusted Publishing
(`id-token: write`) in the `pypi` GitHub environment. Before cutting the first
release, a maintainer registers a pending publisher on PyPI:

- PyPI project name: `quixote-engine`
- Owner: `kenn-io`
- Repository name: `quixote`
- Workflow name: `publish.yml`
- Environment name: `pypi`

A pending publisher does **not** reserve the project name. See PyPI's
[new-project instructions](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)
and [publisher fields](https://docs.pypi.org/trusted-publishers/adding-a-publisher/).

Keep publication separate from candidate generation. The upload job consumes the
checksum-verified artifacts from `.github/workflows/wheels.yml` rather than
rebuilding them, and `scripts/stage_pypi_dist.py` rejects tag, revision,
manifest, or checksum mismatches before upload. Confirm project ownership,
destination, release version, and artifact inventory before tagging
`v<version>`. Creating publishers or environments, changing repository
visibility, tagging, pushing, and uploading require explicit authorization.
After publication, install from PyPI in a clean uv environment and run the
quickstart before announcing availability.
