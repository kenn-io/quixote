#!/bin/bash
# sdk.sh: in the image of a distribution, as root, all C++ examples with its own compiler and the SDK of the release.
set -uo pipefail
. /etc/os-release
case $ID in
  arch) pacman -Sy --noconfirm --needed cmake ninja gcc > /tmp/install.log 2>&1 ;;
  *) { apt-get -qq update && apt-get -qq -y install --no-install-recommends cmake ninja-build g++; } > /tmp/install.log 2>&1 ;;
esac || { tail -n 5 /tmp/install.log; exit 1; }
echo "$PRETTY_NAME, $(g++ --version | head -n 1), $(cmake --version | head -n 1)"
mkdir /tmp/user && cp -r /source/examples /tmp/user && cd /tmp/user || exit 1
{ cmake -S examples/cpp -B build -G Ninja -DCMAKE_PREFIX_PATH=/sdk && cmake --build build --parallel 4; } > build.log 2>&1 ||
  { tail -n 15 build.log; exit 1; }
echo "$(grep -c 'warning:' build.log) warnings"
programs=0 bad=0
for program in build/quixote_*; do
  [ -f "$program" ] && [ -x "$program" ] || continue
  programs=$((programs + 1))
  if timeout 20 "$program" > program.log 2>&1; then
    echo "ok   $(basename "$program"): $(head -n 1 program.log)"
  else
    echo "FAIL $(basename "$program"), exit $?"
    tail -n 3 program.log
    bad=$((bad + 1))
  fi
done
echo "$programs examples, $bad failed"
[ "$programs" -gt 0 ] && [ "$bad" = 0 ]
