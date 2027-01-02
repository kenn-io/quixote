"""The functions that a start runs lie side by side in the library, and in the program if its path is given: see scripts/link_start_first.py.

Linux maps 64 KB of a file around each place that a process touches, and what it has to read from the disk first is more. So if the
order has no effect, a start maps about half of the code. With it, a fifth.
"""
from pathlib import Path
import subprocess
import sys

import quixote as qe


def check(process, name):
    """The process has mapped only a small part of the code in the file of this name."""
    size = mapped = 0
    code = False
    for line in Path(f"/proc/{process}/smaps").read_text().splitlines():
        words = line.split()
        if not words[0].endswith(":"):  # The first line of a mapping: its addresses, its rights and its file.
            code = "x" in words[1] and Path(words[-1]).name.startswith(name)
        elif code and words[0] == "Size:":
            size += int(words[1])
        elif code and words[0] == "Rss:":
            mapped += int(words[1])
    print(f"A start has mapped {mapped} of {size} KB of code in {name}")
    assert 0 < mapped < size * 2 / 5


with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
    assert session.sql("SELECT 1 AS one").collect().rows()[0] == (1,)
check("self", "_native.")
for program in sys.argv[1:]:
    # Nobody reads more than the first line of this, so the program waits with the rest until it is ended.
    with subprocess.Popen([program, "--threads", "1", "SELECT range AS number FROM range(1000000)"], stdout=subprocess.PIPE) as running:
        assert running.stdout.readline().split() == [b"number"]
        check(running.pid, Path(program).name)
        running.kill()
