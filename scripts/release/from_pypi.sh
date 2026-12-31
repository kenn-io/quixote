#!/usr/bin/env bash
# Install a release from PyPI as a user does, in new environments, and run the quickstart.
#
#   scripts/release/from_pypi.sh VERSION [SHA256SUMS]
#
# With the checksums that publish_check.sh has written, it also compares the files on PyPI with those that were tried.
# It needs curl, docker and uv. With QUIXOTE_RELEASE_MAC=HOST (see candidate.sh) it does the same on that Mac.
set -uo pipefail

version=${1:?usage: from_pypi.sh VERSION [SHA256SUMS]}
sums=${2:+$(realpath -e "$2")}
[ $# -lt 2 ] || [ -n "$sums" ] || exit 1
mac=${QUIXOTE_RELEASE_MAC:-}
uv_on_mac=${QUIXOTE_RELEASE_MAC_UV:-uv}
here=$(cd "$(dirname "$0")" && pwd)
folder=$(mktemp -d) && cd "$folder" || exit 1
trap 'rm -rf "$folder"' EXIT
bad=0

curl -sf "https://pypi.org/pypi/quixote-engine/$version/json" -o release.json || { echo "$version is not on PyPI."; exit 1; }
python3 -c 'import json; [print(file["digests"]["sha256"], file["filename"], sep="  ") for file in json.load(open("release.json"))["urls"]]' | sort > sums
echo "$(wc -l < sums) files on PyPI"
if [ -n "$sums" ]; then
  if sort "$sums" | cmp - sums; then echo "ok   they are byte for byte those that were tried"; else echo "FAIL these are other files"; bad=1; fi
fi

git -C "$here" show "v$version:examples/getting_started.py" > getting_started.py ||
  curl -sf "https://raw.githubusercontent.com/kenn-io/quixote/v$version/examples/getting_started.py" -o getting_started.py || exit 1
# An environment with an older release in it would start as well.
cat > which.py <<'EOP'
import sys, quixote
assert quixote.__version__ == sys.argv[1], quixote.__version__
print("ok   Python", sys.version.split()[0], "on", sys.platform)
EOP

# Right after an upload, some of PyPI's servers do not list the version yet, and an installer says that there is none.
install() {
  for _ in {1..7}; do
    uv pip install -q --refresh-package quixote-engine --python "$1" "quixote-engine==$version" pyarrow 2> log && return
    sleep 20
  done
  return 1
}
for python in 3.11 3.14 3.15; do
  uv venv -q --managed-python --python "$python" "python-$python" &&
    install "python-$python/bin/python" &&
    "python-$python/bin/python" getting_started.py > log 2>&1 &&
    "python-$python/bin/python" which.py "$version" || { echo "FAIL Python $python"; tail -n 5 log; bad=1; }
done
docker run --rm --init --cpus 2 --memory 2g -v "$folder:/release:ro" debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 timeout 300 bash -c "
  { apt-get -qq update && apt-get -qq install -y python3-venv; } > /tmp/log 2>&1 && python3 -m venv /tmp/environment &&
  /tmp/environment/bin/pip install -q --disable-pip-version-check quixote-engine==$version pyarrow &&
  /tmp/environment/bin/python /release/getting_started.py > /tmp/log && /tmp/environment/bin/python /release/which.py $version" ||
  { echo "FAIL Debian with pip"; bad=1; }
if [ -n "$mac" ]; then
  there=$(ssh "$mac" 'mktemp -d') && [ -n "$there" ] &&
    scp -q getting_started.py which.py "$mac:$there/" &&
    ssh "$mac" "cd '$there' && export UV_CACHE_DIR=\$PWD/cache UV_PYTHON_INSTALL_DIR=\$PWD/pythons &&
      '$uv_on_mac' venv -q --python 3.13 environment && '$uv_on_mac' pip install -q --python environment/bin/python quixote-engine==$version pyarrow &&
      environment/bin/python getting_started.py > log && environment/bin/python which.py $version" || { echo "FAIL Mac"; bad=1; }
  [ -z "$there" ] || ssh "$mac" "rm -rf '$there'"
else
  echo "NOT TRIED on a Mac: set QUIXOTE_RELEASE_MAC"
fi
if [ "$bad" = 0 ]; then echo "$version from PyPI is good."; else echo "$version from PyPI is NOT GOOD."; exit 1; fi
