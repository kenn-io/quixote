#!/bin/bash
# dbc.sh: in a container, `dbc install quixote` as the guide says, then the same place with the driver of the new wheel.
set -uo pipefail
. /inside/settings.sh
rm -rf "$HOME/.config/adbc"
cd "$(mktemp -d)" || exit 1
uv venv -q environment --python 3.14 && uv pip install -q --python environment/bin/python dbc adbc-driver-manager pyarrow &&
  environment/bin/dbc install quixote &&
  environment/bin/python /source/examples/adbc_dbc.py || exit 1
echo "--- with the driver of the new wheel"
environment/bin/python - <<'PYTHON' && environment/bin/python /source/examples/adbc_dbc.py
import pathlib, zipfile
driver, = (pathlib.Path.home() / ".config/adbc/drivers").glob("quixote_*/*.so")
wheel, = pathlib.Path("/wheels").glob("*-cp314-*.whl")
with zipfile.ZipFile(wheel) as files:
    module, = (name for name in files.namelist() if name.startswith("quixote/_native."))
    driver.write_bytes(files.read(module))  # The Python module is the driver as well.
from adbc_driver_manager import dbapi
with dbapi.connect(driver="quixote", autocommit=True) as connection:
    version = connection.adbc_get_info()["driver_version"]
print("driver", version)
# The driver writes the version 0.8.0rc1 of a wheel as 0.8.0-rc1.
assert version.replace("-", "") == wheel.name.split("-")[1], wheel.name
PYTHON
