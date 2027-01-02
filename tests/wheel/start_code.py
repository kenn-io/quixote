"""The functions that a start runs lie side by side in the library: see scripts/link_start_first.py.

Linux maps 64 KB of a file around each place that a process touches, and what it has to read from the disk first is more. So if the
order has no effect, a start maps about half of the code. With it, a fifth.
"""
from pathlib import Path

import quixote as qe


def code_of_the_library():
    """How many KB of code the library has, and how many of them this process has mapped."""
    size = mapped = 0
    code = False
    for line in Path("/proc/self/smaps").read_text().splitlines():
        words = line.split()
        if not words[0].endswith(":"):  # The first line of a mapping: its addresses, its rights and its file.
            code = "x" in words[1] and Path(words[-1]).name.startswith("_native.")
        elif code and words[0] == "Size:":
            size += int(words[1])
        elif code and words[0] == "Rss:":
            mapped += int(words[1])
    return size, mapped


with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
    assert session.sql("SELECT 1 AS one").collect().rows()[0] == (1,)
size, mapped = code_of_the_library()
print(f"A start has mapped {mapped} of {size} KB of code")
assert 0 < mapped < size * 2 / 5
