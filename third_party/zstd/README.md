# Private Zstandard codec

Selected sources from Zstandard 1.6.0, built by `cmake/Zstd.cmake`.
One line is changed: see `edits` in `third_party/provenance.json`.
The source archive and per-file SHA-256 hashes are recorded in
`third_party/provenance.json`. Both upstream license files are retained; Quixote
uses the BSD license in `LICENSE`, also included in installed packages.

Only common, compression and decompression code is included. Programs, tests,
dictionary construction, legacy versions and multithreaded implementation files
are omitted. Codec calls run inside Quixote's coordinated CPU contexts. No
separate library installation or network access is needed to build the codec.
The private static archive and its CMake dependency are installed with the
optional native Parquet component; codec headers are not a public Quixote API.
