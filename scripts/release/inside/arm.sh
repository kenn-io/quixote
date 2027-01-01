#!/bin/bash
# arm.sh PYTHON: in the image of arm.Dockerfile, the steps of arm_steps.py with a Python for ARM under the emulator.
# Not with `qemu-aarch64 -L`: that also turns `/` into the folder of the libraries, and nothing can be written to disk.
# Memory pages of 64 KiB cannot be tried here: with them the emulator stops in glibc, also for Python alone.
set -u
cd /tmp || exit 1
libraries=/usr/aarch64-linux-gnu/lib
python=$(ls -d "/arm/pythons/cpython-$1".*-linux-aarch64-gnu | head -n 1)
export HOME=/tmp PYTHONHOME=$python PYTHONPATH=/arm/lib-$1 PYTHONDONTWRITEBYTECODE=1
exec qemu-aarch64 "$libraries/ld-linux-aarch64.so.1" --library-path "$libraries:$python/lib" "$python/bin/python$1" /inside/arm_steps.py
