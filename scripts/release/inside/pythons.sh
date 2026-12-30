#!/bin/bash
# pythons.sh PYTHON...: in a container, get the Pythons that the environments use.
. /inside/settings.sh
exec uv python install -q "$@"
