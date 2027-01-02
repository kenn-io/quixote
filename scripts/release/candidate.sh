#!/usr/bin/env bash
# Try the packages of one run of wheels.yml as their users do. It takes about five minutes and publishes nothing.
#
#   scripts/release/candidate.sh RUN
#
# It needs docker, gh, readelf and uv. Everything it fetches and writes is in build/release-check, or in
# $QUIXOTE_RELEASE_WORK/release-check. Each check writes one file in answers/ there, with its exit code in the
# last line. With QUIXOTE_RELEASE_MAC=HOST it also tries the packages on that Mac with Apple silicon, by ssh.
# QUIXOTE_RELEASE_MAC_UV is the path of uv on it, if its shell does not find uv.
set -uo pipefail

run=${1:?usage: candidate.sh RUN}
repository=kenn-io/quixote
here=$(cd "$(dirname "$0")" && pwd)
work=${QUIXOTE_RELEASE_WORK:-$(cd "$here/../.." && pwd)/build}/release-check
packages=$work/packages
answers=$work/answers
mac=${QUIXOTE_RELEASE_MAC:-}
pythons=(3.11 3.12 3.13 3.14 3.15)
planned=()

# answer NAME COMMAND...: run it, and keep what it says and its exit code.
answer() {
  local name=$1
  shift
  "$@" > "$answers/$name" 2>&1
  echo "exit $?" >> "$answers/$name"
}

# Start a check beside at most three others.
check() {
  planned+=("$1")
  while (($(jobs -rp | wc -l) >= 4)); do wait -n; done
  answer "$@" &
}

# container IMAGE COMMAND...: as this user, with the packages, the source and these scripts to read, and /work to write.
container() {
  local image=$1
  shift
  docker run --rm --init --user "$(id -u):$(id -g)" --cpus 4 --memory 6g -w /work \
    -v "$packages/quixote-wheels-linux/linux:/wheels:ro" -v "$work/source:/source:ro" -v "$here/inside:/inside:ro" \
    -v "$work/tools/bin:/tools:ro" -v "$work/shared:/work" "$image" timeout 300 "$@"
}

# distribution IMAGE COMMAND...: as root of a fresh container, because it installs packages of the distribution.
distribution() {
  local image=$1
  shift
  docker run --rm --init --cpus 4 --memory 6g --tmpfs /tmp:exec,size=2g \
    -v "$packages/quixote-wheels-linux/linux:/wheels:ro" -v "$work/source:/source:ro" -v "$here/inside:/inside:ro" \
    -v "$packages/quixote-sdk-linux/sdk-qualified/relocated-parquet:/sdk:ro" "$image" timeout 300 "$@"
}

# program FOLDER IMAGE [options of docker]: the program quixote in an image as it is, without a network.
program() {
  local folder=$packages/$1 image=$2
  shift 2
  docker run --rm --init --network none --cpus 4 --memory 6g -v "$folder:/packages:ro" -v "$here/inside:/inside:ro" "$@" "$image" \
    timeout 300 sh -c 'sh /inside/program.sh /packages/quixote-*.tar.gz "$(ls /packages/*-cp311-*.whl | cut -d - -f 2)"'
}

# The program starts quickly because it opens nothing but the libraries of the system and the limits of its container.
opens_little() {
  local folder=$work/program-start
  rm -rf "$folder" && mkdir "$folder" && tar -xzf "$packages"/quixote-wheels-linux/linux/quixote-*.tar.gz -C "$folder" &&
    strace -f -qq -e trace=open,openat,openat2 -o "$folder/opened" "$folder"/quixote-*/quixote "SELECT 1 AS a" || return 1
  grep -o '"[^"]*"' "$folder/opened" | tr -d '"' | sort | uniq -c
  ! grep -o '"[^"]*"' "$folder/opened" | grep -Ev '^"(/etc/ld\.so\.cache|/(usr/)?lib[^ ]*/lib(c|m|dl|rt|pthread)\.so\.[0-9]|/proc/|/sys/)'
}

on_arm() {
  local python=$1 libraries=$work/arm/lib-$1
  local -x UV_PYTHON_INSTALL_DIR=$work/arm/pythons UV_PYTHON_PREFERENCE=only-managed
  uv python install -q --no-bin "cpython-$python-linux-aarch64-gnu" &&
    uv pip install -q --only-binary :all: --target "$libraries" --python-version "$python" \
      --python-platform aarch64-manylinux_2_28 pyarrow \
      "$packages"/quixote-wheels-linux-aarch64/linux-aarch64/*-cp"${python/./}"-cp"${python/./}"-*.whl &&
    docker run --rm --init --network none --user "$(id -u):$(id -g)" --cpus 4 --memory 6g --tmpfs /tmp:exec,size=2g \
      -v "$work/arm:/arm:ro" -v "$here/inside:/inside:ro" quixote-release-arm timeout 200 /inside/arm.sh "$python"
}

on_mac() {
  local folder
  folder=$(ssh "$mac" 'mktemp -d') && [ -n "$folder" ] || return 1
  ssh "$mac" "mkdir '$folder/wheels' '$folder/inside' '$folder/source'" &&
    scp -q "$packages"/quixote-wheels-macos/macos/*.whl "$packages"/quixote-wheels-macos/macos/quixote-*.tar.gz "$mac:$folder/wheels/" &&
    scp -q "$here"/inside/* "$mac:$folder/inside/" &&
    tar -C "$work/source" -cz README.md docs examples | ssh "$mac" "tar -xz -C '$folder/source'" &&
    ssh "$mac" "UV='${QUIXOTE_RELEASE_MAC_UV:-uv}' bash '$folder/inside/mac.sh'"
  local code=$?
  ssh "$mac" "rm -rf '$folder'"
  return "$code"
}

pypi_page() {
  "$work/pypi/bin/python" "$here/readme.py" \
    "$(ls "$packages"/quixote-wheels-linux/linux/*-cp314-*.whl)" "$site"
}

rm -rf "$packages" "$answers" "$work/source" "$work/shared/environments" "$work/arm"
mkdir -p "$packages" "$answers" "$work/source" "$work/shared" "$work/arm"
for name in quixote-source quixote-release-docs quixote-wheels-{linux,linux-aarch64,macos,windows} quixote-sdk-{linux,linux-aarch64}; do
  gh run download "$run" -R "$repository" -n "$name" -D "$packages/$name" || echo "missing: $name" &
done
wait
tar -xzf "$packages"/quixote-source/*.tar.gz -C "$work/source" --strip-components 1 || exit 1
site=$(dirname "$(ls "$packages"/quixote-release-docs/*/build/docs/site/index.html)") || exit 1
# A run can keep another copy of a wheel in evidence/, as it was before the repair. That is not a package.
wheels=("$packages"/quixote-wheels-*/*/*.whl)
echo "${#wheels[@]} wheels, $(basename "$packages"/quixote-source/*.tar.gz)"
[ "${#wheels[@]}" = 20 ] || { echo "It should be 20 wheels."; exit 1; }

# The uv of this machine can be a link to a program that a container does not have.
uv pip install -q --target "$work/tools" "uv==$(uv --version | cut -d ' ' -f 2)" || exit 1
UV_PROJECT_ENVIRONMENT=$work/pypi uv sync -q --project "$here/../.." --locked --only-group release-check || exit 1
docker build -q -t quixote-release-arm - < "$here/inside/arm.Dockerfile" > /dev/null || exit 1
export UV_NO_PROGRESS=1

almalinux=almalinux:8@sha256:768bedc30fe0a536adb0a65d2eddb7caad364e514fbddd0ae9e026975f590342
ubuntu=ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09
debian=debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
# Arch rebuilds its latest tag every week, so its image could never wait seven days. Its dated tags can.
arch=archlinux:base-20261220.0.641360@sha256:ff915a70e9b20e35d4bd0b596df4d5955ad252c3df03b9fcc8f71890ea5ae334

# Each Python with each set of libraries, on the oldest glibc that the packages promise.
container "$almalinux" /inside/pythons.sh "${pythons[@]}" || exit 1
for libraries in all none pyarrow pandas polars adbc; do
  for python in "${pythons[@]}"; do
    check "python-$python-$libraries" container "$almalinux" /inside/environment.sh "$python" "$libraries"
  done
done
# As a distribution installs Python packages and builds C++ programs.
check pip-almalinux-8 distribution "$almalinux" /inside/pip.sh python3.12
check pip-ubuntu-24.04 distribution "$ubuntu" /inside/pip.sh python3
check pip-debian distribution "$debian" /inside/pip.sh python3
check sdk-ubuntu-24.04 distribution "$ubuntu" /inside/sdk.sh
check sdk-debian distribution "$debian" /inside/sdk.sh
check sdk-arch distribution "$arch" /inside/sdk.sh
check driver-by-dbc container "$almalinux" /inside/dbc.sh
# The program quixote where nothing was installed, on the oldest and on small systems.
for name in almalinux ubuntu debian; do check "program-$name" program quixote-wheels-linux/linux "${!name}"; done
check program-start opens_little
# There may be no ARM machine here. The job of the packages has tested them on one. The emulator tries the oldest and the newest Python.
check arm-files python3 -I "$here/arm_files.py" "$packages/quixote-wheels-linux-aarch64/linux-aarch64" "$packages/quixote-sdk-linux-aarch64"
check program-arm program quixote-wheels-linux-aarch64/linux-aarch64 quixote-release-arm \
  -e EMULATOR=qemu-aarch64 -e QEMU_LD_PREFIX=/usr/aarch64-linux-gnu
check arm-3.11 on_arm 3.11
check arm-3.15 on_arm 3.15
[ -z "$mac" ] || check mac on_mac
check metadata "$work/pypi/bin/twine" check --strict "${wheels[@]}" "$packages"/quixote-source/*.tar.gz
check pypi-page pypi_page
check website python3 -I "$here/check_site.py" "$site"
wait

bad=0
for name in "${planned[@]}"; do
  [ "$(tail -n 1 "$answers/$name")" = "exit 0" ] && continue
  bad=$((bad + 1))
  echo "=== $name"
  tail -n 12 "$answers/$name" | cut -c 1-300
done
echo "$((${#planned[@]} - bad)) of ${#planned[@]} checks are good. Their answers are in $answers"
[ -n "$mac" ] || echo "NOT TRIED on a Mac: set QUIXOTE_RELEASE_MAC"
echo "NOT TRIED on Windows: here only twine has seen these packages. The job of the packages uses them there."
[ "$bad" = 0 ]
