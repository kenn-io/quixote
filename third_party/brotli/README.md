# Private Brotli decoder

Unmodified decoder sources from Brotli 1.2.1, built by `cmake/Brotli.cmake`.
`third_party/provenance.json` records the tag, commit, source archive hash and
per-file SHA-256 hashes. The MIT license in `LICENSE` is also included in
installed packages.

Do not go back to 1.2.0. A crafted stream can make it write out of bounds
(CVE-2026-111497).

Only `c/common`, `c/dec` and the decoder's public headers are included. Quixote
reads Brotli and does not write it, so the encoder is omitted.

`src/parquet/brotli_names.h` renames every external symbol with a `quixote_`
prefix, and the build hides them. An application can therefore link its own
Brotli library. After an update, compare the header with the archive's symbols.
This prints any name that still needs a line there:

```sh
nm -g --defined-only build/dev/libquixote_brotli.a | awk 'NF == 3 && $3 !~ /^quixote_/'
```
