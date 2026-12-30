#!/bin/bash
# environment.sh PYTHON LIBRARIES: in a container, a new environment with the wheel and some libraries, then the first steps in it.
# With all libraries, also every Python block of the README and the guide.
set -uo pipefail
. /inside/settings.sh
python=$1
case $2 in
  none) libraries=() ;;
  adbc) libraries=(adbc-driver-manager) ;;
  all) libraries=(pyarrow pandas polars adbc-driver-manager duckdb) ;;
  *) libraries=("$2") ;;
esac
environment=/work/environments/$python-$2
uv venv -q --clear "$environment" --python "$python" &&
  uv pip install -q --only-binary :all: --python "$environment/bin/python" /wheels/*-cp"${python/./}"-cp"${python/./}"-*.whl "${libraries[@]}" &&
  uv pip check --python "$environment/bin/python" &&
  "$environment/bin/python" /inside/first_steps.py || exit 1
[ "$2" != all ] || "$environment/bin/python" /inside/guide.py /source
