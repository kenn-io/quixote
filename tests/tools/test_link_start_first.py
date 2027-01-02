"""scripts/link_start_first.py with a small library or program in place of Quixote's: of its 60 functions, a start runs three."""
import ctypes
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or not all(shutil.which(tool) for tool in ("gcc", "objcopy", "objdump", "nm")),
    reason="needs GCC and binutils on Linux")
SCRIPT = Path(__file__).resolve().parents[2] / "scripts/link_start_first.py"
NEEDED = ("f7", "f29", "f51")


@pytest.fixture
def script():
    spec = importlib.util.spec_from_file_location("link_start_first", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # Several threads can come to the same breakpoint at once.
    module.PROGRAM = f"""
import ctypes, pathlib, sys, threading
library = ctypes.CDLL(str(next((pathlib.Path(sys.argv[1]) / "quixote").glob("small*.so"))))
threads = [threading.Thread(target=library.start, args=(i,)) for i in range(8 if sys.argv[2] == "read" else 1)]
for thread in threads: thread.start()
for thread in threads: thread.join()
"""
    return module


@pytest.fixture
def link(tmp_path, script, monkeypatch):
    """Links the library with the script, as CMake does, and gives its path."""
    for part in range(3):  # Each function has more than a page, so that it matters where it is.
        source = "".join(f"__attribute__((noinline)) int f{i}(int x) {{ __asm__ volatile(\".skip 5000, 0x90\"); return x + {i}; }}\n"
                         for i in range(part * 20, part * 20 + 20))
        (tmp_path / f"part{part}.c").write_text(source)
    (tmp_path / "start.c").write_text("".join(f"int {name}(int);" for name in NEEDED) +
                                      f"int start(int x) {{ return {' + '.join(f'{name}(x)' for name in NEEDED)}; }}\n")
    for source in tmp_path.glob("*.c"):
        subprocess.run(["gcc", "-O1", "-fPIC", "-ffunction-sections", "-c", source, "-o", source.with_suffix(".o")], check=True)
    subprocess.run(["ar", "rcs", tmp_path / "libparts.a", *sorted(tmp_path.glob("part*.o"))], check=True)
    (tmp_path / "package").mkdir()

    def run(*options):
        library = tmp_path / "small.so"
        monkeypatch.setattr(sys, "argv", [str(SCRIPT), "objcopy", "objdump", str(tmp_path / "package"), "gcc", "-shared", *options, "-o",
                                          str(library), str(tmp_path / "start.o"), "-Wl,--whole-archive", str(tmp_path / "libparts.a"),
                                          "-Wl,--no-whole-archive"])
        script.main()
        return library
    return run


def places(library):
    table = subprocess.run(["nm", "-D", "--defined-only", library], capture_output=True, text=True, check=True).stdout
    return {words[2]: int(words[0], 16) for words in map(str.split, table.splitlines())}


def check_all_functions(library):
    loaded = ctypes.CDLL(str(library))
    assert loaded.start(1) == 3 + sum(int(name[1:]) for name in NEEDED)
    assert [loaded[f"f{i}"](100) for i in range(60)] == list(range(100, 160))


def test_the_functions_of_a_start_lie_side_by_side(link):
    at = places(link())
    ends = [at[name] for name in (*NEEDED, "start")]
    assert max(ends) - min(ends) < 4 * 5100 < at["f59"] - at["f0"]


def test_a_library_without_names_works_and_has_the_same_order(link, tmp_path):
    with_names = places(link())
    library = link("-s")
    assert not subprocess.run(["nm", library], capture_output=True, text=True).stdout
    assert places(library) == with_names
    check_all_functions(library)
    assert {path.name for path in tmp_path.iterdir() if path.is_dir()} == {"package"}  # Nothing else is left.


def test_a_program_is_recorded_as_it_runs(link, script, monkeypatch, tmp_path):
    answer = 3 + sum(int(name[1:]) for name in NEEDED)
    # As the program quixote, it gets options first. It runs f40 only if it has to write CSV.
    (tmp_path / "main.c").write_text(f"""#include <string.h>
int start(int); int f40(int);
int main(int count, char** words) {{
  if (count < 5 || strcmp(words[1], "--threads") || strcmp(words[3], "--temp-directory")) return 2;
  for (int i = 5; i < count; ++i) if (!strcmp(words[i], "csv") && f40(1) != 41) return 3;
  return start(1) != {answer};
}}
""")
    subprocess.run(["gcc", "-O1", "-ffunction-sections", "-c", tmp_path / "main.c", "-o", tmp_path / "main.o"], check=True)
    program = tmp_path / "small"

    def link_program(*options):
        monkeypatch.setattr(sys, "argv", [str(SCRIPT), "objcopy", "objdump", "-", "gcc", *options, "-o", str(program), str(tmp_path / "main.o"),
                                          str(tmp_path / "start.o"), "-Wl,--whole-archive", str(tmp_path / "libparts.a"), "-Wl,--no-whole-archive"])
        script.main()
        subprocess.run([program, "--threads", "1", "--temp-directory", "."], check=True)
    link_program()
    table = subprocess.run(["nm", "--defined-only", program], capture_output=True, text=True, check=True).stdout
    at = {words[2]: int(words[0], 16) for words in map(str.split, table.splitlines())}
    together = [at[name] for name in (*NEEDED, "f40", "start")]
    assert max(together) - min(together) < 5 * 5100 < at["f59"] - at["f0"]
    link_program("-s")
    assert not subprocess.run(["nm", program], capture_output=True, text=True).stdout
    # Its own code can change alone, and the list of the package in the same folder is another one.
    link()
    monkeypatch.setattr(script, "record", lambda *_: pytest.fail("recorded again"))
    link_program()
    with (tmp_path / "main.c").open("a") as source:
        source.write("int another(void) { return 1; }\n")
    subprocess.run(["gcc", "-O1", "-ffunction-sections", "-c", tmp_path / "main.c", "-o", tmp_path / "main.o"], check=True)
    with pytest.raises(pytest.fail.Exception, match="recorded again"):
        link_program()


def test_the_list_is_made_again_only_for_another_library(link, script, monkeypatch, tmp_path):
    first = places(link())
    monkeypatch.setattr(script, "record", lambda *_: pytest.fail("recorded again"))
    assert places(link()) == first
    # The same files again, as after another build: only their times differ.
    parts = sorted(tmp_path.glob("part*.o"))
    for i, part in enumerate(parts):
        os.utime(part, (1_000_000 + i,) * 2)
    before = (tmp_path / "libparts.a").read_bytes()
    (tmp_path / "libparts.a").unlink()
    subprocess.run(["ar", "rcsU", tmp_path / "libparts.a", *parts], check=True)
    assert (tmp_path / "libparts.a").read_bytes() != before
    assert places(link()) == first
    # The binding to Python is another one for each version, and the library that it uses too.
    shutil.copy(tmp_path / "part1.o", tmp_path / "extra.o")
    subprocess.run(["ar", "rcs", tmp_path / "libnanobind-static.a", tmp_path / "extra.o"], check=True)
    assert places(link(str(tmp_path / "libnanobind-static.a"))).keys() == first.keys()
    subprocess.run(["ar", "ds", tmp_path / "libparts.a", "part0.o"], check=True)
    subprocess.run(["ar", "rs", tmp_path / "libparts.a", tmp_path / "part0.o"], check=True)  # The same files, in another order.
    with pytest.raises(pytest.fail.Exception, match="recorded again"):
        link()


@pytest.mark.parametrize("does, error", [
    ("os.abort()", "ended with status"),
    ("os.kill(os.getppid(), signal.SIGALRM); time.sleep(60)", "does not end"),
    ("pass", "no function of the library has run"),
])
def test_the_build_fails_if_nothing_is_recorded(script, tmp_path, link, does, error):
    script.PROGRAM = f"import os, signal, sys, time\nif sys.argv[2] == 'read': {does}"
    with pytest.raises(script.Unable, match=error):
        link()
    assert not (tmp_path / "start_functions.txt").exists()
    at = places(tmp_path / "small.so")
    assert at["f51"] - at["f7"] > 40 * 5000  # Without the order, the functions are far apart.


def test_the_build_fails_if_the_functions_have_no_sections(link, script, tmp_path):
    for source in tmp_path.glob("*.c"):
        subprocess.run(["gcc", "-O1", "-fPIC", "-c", source, "-o", source.with_suffix(".o")], check=True)
    subprocess.run(["ar", "rcs", tmp_path / "libparts.a", *sorted(tmp_path.glob("part*.o"))], check=True)
    with pytest.raises(script.Unable, match="section of its own"):
        link()


def test_the_command_says_why_it_fails(link, tmp_path):
    (tmp_path / "start_functions.txt").write_text("")
    command = [sys.executable, SCRIPT, "objcopy", "objdump", tmp_path / "package", "gcc", "-shared", "-o", tmp_path / "small.so",
               tmp_path / "start.o", tmp_path / "libparts.a"]
    failed = subprocess.run(command, capture_output=True, text=True)
    assert failed.returncode == 1 and failed.stderr.startswith("link_start_first.py: the package does not work here: ")
