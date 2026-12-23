---
type: Reference
title: "Provenance and qualification"
description: "Record component provenance and qualification for the query engine."
generated: { by: human:wesm, at: "2026-11-11T15:12:29Z" }
---

# Provenance and qualification

Quixote implements its own runtime, budgeted ownership, bound expressions and
batch kernels. It does not fork Arrow's object model or link Arrow into the core.
The development ledger records measured performance and qualification scope.

The private bit utilities originate at Arrow commit
`9b34c4a6a8856212b885f6a1e934795af04f3192`; license notices are retained. The
namespaced nanoarrow 0.9.0 bundle has its release/archive hashes and generation
command in [third-party provenance](../third_party/provenance.json). C++ uses
exported exceptions, not a vendored Status/Result layer. The Python build uses
nanobind 3.1.0 and scikit-build-core 1.1.1; uv.lock fixes build and test dependencies.

The numeric grouping hash adapts 21 lines of Arrow's integer multiply/byte-swap
and hash-combine primitives from that clean pin. The private table, expression
consumption and bounded merge are Quixote code. The exact source fragments and
full-file hashes are in [the grouping inventory](design/slice4-grouping-provenance.json);
154 inspected lines include sum/count behavioral references. No generic Arrow
grouping table, row encoder, registry or object model is copied.

Linux qualification uses GCC 15.2/libstdc++, CMake 4.2.3, Ninja 1.13.2 and regular
CPython 3.14.4. Native archives are static/PIC; normal platform C/C++ libraries
remain shared. This is not a hermetic SDK or a fully static executable claim.
Wheels target the qualified host's OS/CPython ABI. Native Apple M4 qualification
uses Apple Clang/libc++ and separate macOS artifacts. Neither platform's checks
establish manylinux, abi3, universal macOS binaries or older macOS compatibility.

The optional Arrow adapter is qualified against the existing research SDK derived
from the Arrow pin above. That worktree carries research edits; this is not a
claim of a pristine upstream SDK build. The adapter uses official C bridge APIs;
its test process is separate from PyArrow 26.0.0. SDK/header/library hashes and
actual ELF dependency resolution are captured by the installation harness.

The optional scheduled Parquet component owns its numeric decoding and uses
the pinned SDK only for independent test fixtures and benchmark controls.
Its private flat-int64 cursor adapts V1/V2 level and dictionary initialization
from `cpp/src/parquet/column_reader.cc` at the clean Arrow pin above; that file is
unchanged in the research worktree. Quixote owns page framing and range reads;
its V2 decompression/level-prefix handling follows that same clean source.
The hybrid RLE decoder and fixed-width unpacking are Quixote code following the
Parquet encoding specification. Legacy BIT_PACKED levels use the specified MSB
order; hybrid literals use LSB order. Dictionaries retain immutable page bytes.
The private delta decoder is an independent implementation of
[DELTA_BINARY_PACKED](https://github.com/apache/parquet-format/blob/master/Encodings.md#delta-encoding-delta_binary_packed--5).
The clean-pin Arrow decoder and wrapping tests served as behavior references;
its object model, allocator and decoder implementation were not copied. Input
and width tables remain views into the retained page; read/skip state is fixed.
The private integer delta encoder independently implements the same format.
It uses Arrow's 128/256-value block geometry as a behavior reference, unsigned
wrapping arithmetic, fixed local scratch and budgeted output. Official Arrow
decodes its wire output in tests; no Arrow encoder implementation is copied.
Automatic writer selection remains staged because mixed-query latency gates
have not passed. The normal writer still emits PLAIN/V2.
Width-specialized eight-value packing is Quixote code, with zero-filled tails.
Independent Arrow decoding, literal wire goldens and byte equality against the
earlier encoder qualify the optimization; native Apple O2 vectorizes several
packing paths, including the profiled 5-bit case. These private-code checks do
not establish installed-package or default-writer performance improvements.
Vendored Zstandard 1.5.7 supplies compression/decompression through its C API and
a private PIC static archive. Its 64 selected upstream files are unmodified;
archive/file hashes and licenses are recorded in third-party provenance.
Vendored Brotli 1.2.1 supplies decompression only, through its streaming C API and
a private PIC static archive of 31 unmodified upstream files. A header renames its
external symbols, so an application's own Brotli neither clashes with it nor
replaces it. Footer
interpretation and the private schema/group/range representation are Quixote
code over the generated Thrift types; nullability comes from that private schema.
No research-patched algorithm is imported.

The bounded numeric writer implements PLAIN/V2 encoding, compact footer emission
and atomic local-file publication. Its [source inventory](design/slice4-writer-provenance.json)
records 271 inspected clean-pin lines for header/footer layouts and V2 compression
behavior. No Arrow writer, properties or encoder object model is copied.

The generated `parquet_types.{h,cpp,tcc}` files are copied from the clean pin,
with private namespace/guards and the Arrow platform include replaced. Wire
enums have fixed signed 32-bit underlying types so unknown values remain defined
until validation rejects malformed or unsupported input. The
compiler was Thrift 0.23.0; runtime is pinned to 0.24.0. Source/copy/archive hashes
are in third-party provenance. The minimal runtime subset is vendored in
`src/vendor/thrift`: three implementation files (protocol, memory transport and
transport exceptions), their required headers, and local POSIX/C++20 config.
Namespaces and include paths are private; all code is compiled static/PIC with
hidden visibility directly into the Parquet archive. There is no separate Thrift
library or Boost build requirement. No socket, RPC, TLS, compression transport,
compiler, or UUID implementation is included. The dependency license and notice
accompany native installs and Parquet wheels.

Standalone native/Python qualification disables Arrow and Parquet discovery for
consumer and wheel builds. The independent SDK remains in fixture/reference
tests, the optional Arrow adapter and an explicit host-first consumer. Python
interop checks PyArrow 26.0.0's own mapped libraries. Zstandard's selected
compression/decompression build has hidden symbols, tracing disabled, and no
shared runtime dependency. Decoder workspace uses the query's budgeted
`MutableBuffer` and a static Zstd context; see the memory contract for accounting
boundaries.

The offline [numeric corpus](../tests/fixtures/parquet/README.md) includes Arrow,
DuckDB and Polars writers plus unchanged page payloads from parquet-mr. Apache
parquet-testing is pinned to `56653c437c8092f704a092d0d1d4e600124cd49f`;
fixture manifests record original/output hashes and any footer-only extraction.
Native and Python queries verify exact values, nulls, sparse filtering, stream
ownership and failures. The corpus documentation identifies excluded bad-data
cases rather than treating unsupported-schema rejection as decoder coverage.

The optional TBB backend uses external oneTBB headers and shared runtime. Linux
qualification uses clean pin `3046c8b0c29df995980003ea24f4d78c80ec0c8d`
(2023.1.0, interface 12190), with the research SDK and a separate Release build
preloaded by the host. Their hashes differ; both run the same query tests.
Native ASan/UBSan instruments Quixote and the adapter code, not the supplied
oneTBB runtime. Version-report fault injection tests our rejection diagnostic;
it is not evidence of compatibility with an actual older or newer ABI.

Evidence is preserved in the shared research workspace, with per-task frozen
source, logs and binary hashes. Qualification before the initial Git baseline
uses those snapshots to identify tested revisions. Later work also records its
commit. The development ledger records the checkpoints and limitations.

Budget counters cover engine execution allocations and distinguish caller-held
output from working reservations. They do not cover total RSS, foreign producer
allocation, allocator overhead, all metadata or thread stacks. Python sanitizer
runs disable leak detection in the mixed third-party interpreter; native tests
also run under ASan/UBSan. See the memory and runtime contracts for exact scope.
