#!/bin/bash
# mac.sh: on a Mac with Apple silicon, each Python alone and with all libraries, then pip by name. candidate.sh puts it into a
# new folder beside wheels/ and source/, and deletes the folder afterwards. UV is the path of uv. macOS has bash 3.2.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
export HOME=$PWD/home TMPDIR=$PWD/tmp UV_CACHE_DIR=$PWD/uv-cache UV_PYTHON_INSTALL_DIR=$PWD/pythons UV_NO_PROGRESS=1 QUIXOTE_CPU_THREADS=4
mkdir -p "$HOME" "$TMPDIR"
bad=0
echo "macOS $(sw_vers -productVersion)"
for python in 3.11 3.12 3.13 3.14 3.15; do
  "$UV" python install -q "$python" || exit 1
  for libraries in "" "pyarrow pandas polars adbc-driver-manager duckdb"; do
    echo "=== Python $python with ${libraries:-nothing}"
    # shellcheck disable=SC2086  # The names are separate words.
    "$UV" venv -q --clear environment --python "$python" &&
      "$UV" pip install -q --only-binary :all: --python environment/bin/python wheels/*-cp"${python/./}"-cp"${python/./}"-*.whl $libraries &&
      "$UV" pip check --python environment/bin/python &&
      environment/bin/python inside/first_steps.py &&
      { [ -z "$libraries" ] || environment/bin/python inside/guide.py source; } || { echo "FAIL"; bad=1; }
  done
done
echo "=== the program"
sh inside/program.sh "$PWD/wheels/quixote-macos-arm64.tar.gz" "$(ls wheels/*-cp311-*.whl | cut -d - -f 2)" || bad=1
echo "=== pip by name"
"$UV" venv -q --clear --seed environment --python 3.14 &&
  environment/bin/pip install -q --no-index --find-links wheels quixote-engine &&
  environment/bin/python inside/first_steps.py &&
  codesign --verify environment/lib/python3.14/site-packages/quixote/*.so || bad=1
exit "$bad"
