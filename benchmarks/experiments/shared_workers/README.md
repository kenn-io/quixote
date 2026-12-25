# Shared CPU/I/O dispatch

This staged experiment follows the [read-handoff study](../read_handoff/README.md).
Public query/interchange APIs and memory admission are unchanged. The main engine
source and approved runtime composition have not adopted this experiment.

The runtime admits CPU callbacks up to N, I/O bodies up to M and physical runtime
callbacks up to K=N+M. CPU grants survive cleanup and query-capture release.
An I/O grant ends after its body and captures finish; its physical callback slot
survives any continued CPU turn and cleanup. No caller joins execution.

The plain backend shares K threads. The TBB backend enqueues CPU work into an
arena with K as its ceiling and zero reserved external slots. It provisions K
separate blocking-I/O carriers so continued CPU turns cannot occupy all read
workers. Runtime CPU and I/O grants still bound active work; global TBB settings
are unchanged. Provisioning these carriers has a memory cost to measure.

An arena ceiling does not guarantee worker availability. A global TBB worker
limit of one reproduces a blocked read starving an independent collect() when
both use the arena. Separate I/O carriers restore progress. CPU and I/O pending
counts also need separate bounds: epilogues in both facilities can overlap after
runtime grants retire. A combined bound rejected valid writer work on M4.
Each facility keeps its existing bounded queue; drain/close wait for both.

The private executor interface carries an explicit TaskRole. Every active
wrapper forwards it. Context state remains independent of worker identity.

The guards use real executors and test:

- Queued-read progress while another read and a continued CPU turn stay held,
  including continuation on the completing read worker and repeated runtime use.
- CPU ownership through foreign cleanup.
- collect() progress with one available TBB worker and blocked I/O.
- Independent queue capacity when both facilities are occupied.
- Early completion, query order, first error, cancellation, capture/exception
  cleanup, drain, real allocation failures and subsequent I/O progress.

Reproduce from the pinned observer snapshot with the shared runner and host
paths, following [the experiment guide](../../../docs/experiments.md):

1. `build setup-tests.toml` registers the initial guards.
2. `qualify baseline.toml` records the old two-pool continuation failures.
   Freeze exact failing sources and images before staging changes.
3. `build stage.toml`, then `build test-ports.toml`, applies the shared runtime
   and ports setup that assumed CPU-only drain/identity. The latter copies the
   callback observer from tests/support.
4. `qualify tbb-limit-red.toml` reproduces arena starvation.
5. `build io-dispatch.toml` introduces role routing and independent I/O carriers;
   `qualify tbb-queue-red.toml` reproduces the combined pending-count rejection.
6. `build queue-capacity.toml` separates facility retirement accounting.
7. `qualify qualify-io.toml` and `qualify qualify-writer.toml` run focused checks.
   `ctest all-native.toml` builds, tests, freezes and prunes each executable.
   Reuse the qualified sanitizer cache with `build configure-sanitize.toml`
   and `ctest all-sanitize.toml`.
8. `qualify qualify-final-contracts.toml` checks borrowed and queued continuation.
   `check ../finite_completion/installed.toml` reuses the complete installation
   harness for SDKs, relocated consumers and isolated wheels. Pin the staged
   runtime/executor sources and installation script in the host paths file.
   On Linux, expose the local mold directory in PATH and pass its explicit
   linker flags through LDFLAGS for wheels and downstream consumers too.
   Freeze qualified packages, test images and logs before removing the temporary
   installation workspace; retain no SDK build trees or environments.
9. Preserve the old query probe as shared-workers-observer-control, with its
   qualified hash. `build probe-checks.toml` replaces the separate-thread trace
   assumption with checks that each read/decode operation stays inside its task
   role. `qualify probe.toml` rebuilds with task tracing disabled and checks both
   continuation modes. Freeze the new image before timing.
10. `run file-screen.toml` and `run memory-screen.toml` compare shared/queued
    dispatch with the normal continuation control and preserved Acero controls.
    Work, budgets, arrivals and held-storage assertions match the preceding
    studies. The three-block screen tests scheduling effects; original isolated
    Parquet controls and independent seven-block confirmations remain required.
11. Keep CPU diagnostics separate from timing. profile-memory-linux.toml uses
    the qualified per-thread timer adapter and matching libc symbols;
    profile-memory-apple.toml uses native samples and checks image UUIDs.
    cpu-carriers.toml keeps five CPU grants and varies I/O capacity on memory
    input, with the previous runtime as a negative control. It changes backend
    worker/queue capacity together and does not establish a cache or affinity cause.

Do not recopy the original callback observer or progress source after applying
io-dispatch.patch; that patch upgrades their private submission signatures.
diagnose-writer.toml permits backend instrumentation and is diagnostic only.

Installed checks do not establish retained-memory or performance acceptance.
Keep the normal/observer and original Acero/page controls, CPU and mixed tails.
Plain remains the default. Preserve the four unrelated Root edits; no unqualified
runtime integration, new dependency or different job representation is implied.
