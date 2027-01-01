---
type: Explanation
title: "Query compilation"
description: "Scope and contracts for optional ahead-of-time compilation of physical query plans."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:54:24Z" }
---

# Query compilation

Nothing of this is in the tree as of December 2026. Interpreted operators come
first: a compiler needs their contracts to be settled, and a public benchmark that
shows what it gains.

Quixote should execute both interpreted and ahead-of-time (AOT) compiled
physical plans. The compiler is optional, so deployed applications should be
able to link generated objects with the runtime without LLVM. Existing compiler
implementations are research snapshots, not an integrated public API. This
document scopes the next compiler increment. It does not change the
[engine contracts](engine.md) or declare performance acceptance.

## What to compile

Compile typed pipelines between materialization or blocking boundaries. Fuse
eligible predicates, projections, and aggregate updates so values can stay in
registers and unnecessary scratch vectors disappear. Specialize types,
nullability, and expression structure. Keep parameters and input bindings
dynamic unless the caller explicitly chooses to compile them as constants.

The runtime continues to own source I/O, admission, scheduling, allocation,
cancellation, output ordering, and Arrow C Data and C Stream lifetimes.
Generated invocations process bounded work on context-owned state, then yield
through the existing ready, waiting, and finished protocol. Compilation must not
turn a pipeline into an uninterruptible whole-query loop or create another
worker pool. Aggregation merge and other blocking boundaries stay explicit.

The private call boundary borrows input and validity views and receives output
or accumulator storage allocated by the runtime. Generated code retains no
foreign buffers or runtime objects. Preserve nulls, offsets, aliases, tails, and
the arithmetic semantics of each type. Parquet page encodings remain runtime
facts, so schema specialization does not prove an entire file uses one encoding.

## Compiler and deployment

Reuse the typed bound-plan lowering explored by the optional LLVM compiler. Emit
a native object plus the metadata needed to bind columns, parameters, and
context state, then link it into an application or static archive alongside
Quixote. The artifact and runtime must use the same qualified build and target,
because the private generated-code interface is not a stable cross-version ABI.
Record target architecture and features and reject incompatible bindings before
execution. Start with static linking rather than adding a dynamic plugin loader.

Keep LLVM in the build-time compiler component. AOT and reusable JIT should
share plan lowering where practical, because emitting the same optimized code
ahead of time does not itself improve execution speed. AOT removes runtime
compilation and its heap and code-cache management from the deployed process.
Additional offline optimization is a later experiment, not a prerequisite or a
promised gain. MLIR remains an option for plan and representation
transformations when a concrete lowering need justifies it.

## Evidence and first deliverable

Earlier AOT research executes a finite catalog of seven expression shapes
through the real pipeline. Later staged ORC work lowers bound expressions and
reuses generated code, including Parquet projection and reduction after
hydration. None is yet a general packaged AOT query compiler.

Compound AOT screens show substantial gains over the original evaluator, but
often lose to handwritten fusion. Later simple-workload compiler screens still
lose to reused interpreted SIMD execution. The compiler research index and
execution-cost study preserve those distinctions. These results support
evaluating pipeline fusion, but do not establish that AOT is universally faster.

The first deliverable should compile a parameterized numeric scan, filter,
project, and reduction to an object that a standalone consumer links and runs
over multiple input bindings. Support both materialized projection and scalar
reduction, required and nullable input, and memory and Parquet sources. Retain
the original simple workload alongside a compound expression. Exact TPC-H Q6 is
a subsequent usable target once Date32 and decimal lowering are qualified.

Verify output and failure semantics against an independent oracle and the
interpreter. Exercise one-worker progress, retained C Stream output,
cancellation, real budget exhaustion, and concurrent use. Inspect the actual
generated loops on Linux/x86 and native Apple Silicon. Compare whole queries
with the strongest interpreted and handwritten fused controls, separating
offline compile time, startup, and execution, and reporting CPU, working and
held memory, and mixed-query tails. Inspect the linked consumer's actual
dependencies to establish that LLVM is absent. These checks supplement the
original Acero and page acceptance gates.
