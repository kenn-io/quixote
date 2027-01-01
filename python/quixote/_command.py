# SPDX-License-Identifier: MIT
"""The command `quixote`. It runs the same code as the program that each release has on GitHub, out of the engine of this package."""
from __future__ import annotations

import os
import signal
import sys

from . import _native


def main() -> int:
    # Python has its own ways with these signals. A program in a shell ends by them.
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    if hasattr(signal, "SIGPIPE"):
        signal.signal(signal.SIGPIPE, signal.SIG_DFL)
    code = _native._run_command([os.fsencode(argument) for argument in ["quixote", *sys.argv[1:]]])
    if code == 130 and os.name == "posix":
        os.kill(os.getpid(), signal.SIGINT)
    return code


if __name__ == "__main__":
    sys.exit(main())
