#!/bin/bash
# pip.sh PYTHON: in the image of a distribution, as root, with its own Python and pip. pip finds the wheel by its name.
set -uo pipefail
. /etc/os-release
case $ID in
  almalinux) dnf -q -y install "$1" "$1-pip" > /tmp/install.log 2>&1 ;;
  *) { apt-get -qq update && apt-get -qq -y install python3-venv; } > /tmp/install.log 2>&1 ;;
esac || { tail -n 5 /tmp/install.log; exit 1; }
"$1" -m venv /tmp/environment && . /tmp/environment/bin/activate || exit 1
echo "$PRETTY_NAME, $(python --version), $(pip --version | cut -d ' ' -f 1,2), $(ldd --version 2>&1 | head -n 1)"
export PIP_DISABLE_PIP_VERSION_CHECK=1
pip install -q --no-index --find-links /wheels quixote-engine &&
  pip install -q pyarrow adbc-driver-manager &&
  pip check &&
  python /inside/first_steps.py &&
  python /inside/guide.py /source README getting_started adbc_query
