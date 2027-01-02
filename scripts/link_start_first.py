"""Link the Python module, or the program quixote, so that the functions that a start runs lie side by side.

    link_start_first.py OBJCOPY OBJDUMP PACKAGE LINK-COMMAND...

PACKAGE is the folder with the Python files of the package, or - for the program.

CMake calls this in place of the linker if QUIXOTE_START_TOGETHER is on, as for the Linux wheels and the program of a release. The
first import and query after a machine has started read the library from the disk. Linux reads 128 KB around each place that is
touched, and the functions of a start are all over the file.

So this links once and runs a few typical queries, with a breakpoint on each function. Then it gives the sections of the
functions that ran a name that linkers keep together, in copies of the object files, and links those. The code is the same, only
its place is another. If that does not work, the build fails: a wheel without the order would look like any other.

The benchmarks of pull requests build without this, because they compare two sources. But the addresses alone can change the time of a
query by 3 %. So compare the wheel with their build of the same commit once for each release, with everything in memory and on a quiet
machine. Two wheels of one commit can have another order if the processors that built them have other instructions, because then
other versions of some functions run.
"""
import concurrent.futures
import ctypes
import hashlib
import os
from pathlib import Path
import platform
import signal
import struct
import subprocess
import sys
import tempfile
import time

# What people do with the package and the program. Code that runs here lies together, and all other code is where it was. With one
# thread, so that the same functions run each time and two builds of one source are the same. Some 100 that only several threads need
# are left out.
QUERIES = """
SELECT 1 AS one
SELECT count(*) FROM trips
SELECT count(*), sum(fare), avg(distance), min(day), max(day) FROM trips WHERE zone <> 3
SELECT zone, count(*) AS c, sum(fare) FROM trips GROUP BY zone ORDER BY c DESC LIMIT 10
SELECT name, count(DISTINCT zone) AS u FROM trips WHERE name <> '' GROUP BY name ORDER BY u DESC, name LIMIT 10
SELECT * FROM trips WHERE name LIKE '%7%' ORDER BY at DESC LIMIT 10
SELECT date_trunc('hour', at) AS hour, count(*) FROM trips WHERE day >= DATE '2024-01-02' GROUP BY hour ORDER BY hour
SELECT z.borough, sum(t.fare) AS s FROM trips AS t JOIN zones AS z ON t.zone = z.zone GROUP BY z.borough ORDER BY s DESC
SELECT zone, at, row_number() OVER (PARTITION BY zone ORDER BY at) AS n FROM trips ORDER BY zone, n LIMIT 10
WITH best AS (SELECT zone, max(fare) AS fare FROM trips GROUP BY zone) SELECT t.* FROM trips AS t JOIN best USING (zone, fare)
"""
PROGRAM = """
import sys
import quixote as qe
with qe.Runtime(cpu_threads=1, spill_directory=sys.argv[1]) as runtime, qe.Session(runtime) as session:
    for statement in sys.argv[3:]:
        if statement.startswith(("COPY", "CREATE")):
            session.execute(statement)
        else:
            result = session.sql(statement).collect()
            print(result.schema.names, len(list(result.rows())))
"""


def statements(folder):
    """The statements that write the files for the queries, and the queries with what they need."""
    write = [f"COPY (SELECT range % 11 AS zone, 'name ' || range % 97 AS name, range * 0.25e0 AS fare, range % 31 * 0.5e0 AS distance, "
             f"TIMESTAMP '2024-01-01' + INTERVAL '1 minute' * range AS at, DATE '2024-01-01' + (range // 1440)::INTEGER AS day "
             f"FROM range({part} * 3000, ({part} + 1) * 3000)) TO '{folder}/trips_{part}.parquet'" for part in range(3)]
    read = [f"CREATE VIEW trips AS SELECT * FROM read_parquet('{folder}/trips_*.parquet')",
            "CREATE TABLE zones AS SELECT range AS zone, 'borough ' || range % 3 AS borough FROM range(11)", *QUERIES.strip().splitlines()]
    return write, read


class Unable(Exception):
    """Why the functions of a start cannot be found."""


class Tracer:
    TRACE_ME, CONTINUE, SET_OPTIONS, GET_REGISTERS, SET_REGISTERS = 0, 7, 0x4200, 0x4204, 0x4205
    FOLLOW_THREADS, END_WITH_TRACER = 0x8, 0x100000
    ALL_THREADS = 0x40000000
    # The instruction of a breakpoint, the place of the program counter among the registers, and how far that is behind it then.
    MACHINES = {"x86_64": (b"\xcc", 16, 1), "aarch64": (b"\x00\x00\x20\xd4", 32, 0)}

    def __init__(self):
        if platform.machine() not in self.MACHINES:
            raise Unable(f"breakpoints on {platform.machine()} are not known here")
        self.breakpoint, self.counter, self.behind = self.MACHINES[platform.machine()]
        self.libc = ctypes.CDLL(None, use_errno=True)
        self.libc.ptrace.argtypes = [ctypes.c_long] * 2 + [ctypes.c_void_p] * 2

    @staticmethod
    def too_slow(*_):
        raise Unable("the traced program does not end")

    def call(self, request, thread, address=0, data=0):
        if self.libc.ptrace(request, thread, address, data) == -1:
            raise Unable("ptrace: " + os.strerror(ctypes.get_errno()))

    def registers(self, thread, request, values):
        part = (ctypes.c_uint64 * 2)(ctypes.addressof(values), ctypes.sizeof(values))
        self.call(request, thread, 1, ctypes.addressof(part))  # 1 are the general registers.

    def run(self, command, environment, image, places, library):
        """The entries of `places`, by offset in the file `library`, at which the command has been. It uses `image`, a copy of that."""
        original = library.read_bytes()
        changed = bytearray(original)
        for place in places:
            changed[place:place + len(self.breakpoint)] = self.breakpoint
        image.unlink()  # It can be a link to the library itself.
        image.write_bytes(changed)
        image.chmod(0o755)
        process = os.fork()
        if not process:
            try:
                os.dup2(os.open(os.devnull, os.O_WRONLY), 1)
                self.call(self.TRACE_ME, 0)
                os.execve(command[0], command, environment)
            finally:
                os._exit(127)
        reached, mapped, memory = set(), [], None
        signal.signal(signal.SIGALRM, self.too_slow)
        signal.alarm(120)
        try:
            while True:
                thread, status = os.waitpid(-1, self.ALL_THREADS)
                if not os.WIFSTOPPED(status):
                    if thread != process:
                        continue
                    if memory is None:
                        raise Unable("a process may not trace another one here")
                    if status:
                        raise Unable(f"the traced program has ended with status {status}")
                    return reached
                stop, passed_on = os.WSTOPSIG(status), 0
                if memory is None:  # The program has just begun.
                    self.call(self.SET_OPTIONS, process, 0, self.FOLLOW_THREADS | self.END_WITH_TRACER)
                    memory = os.open(f"/proc/{process}/mem", os.O_RDWR)
                elif stop == signal.SIGTRAP and not status >> 16:
                    values = (ctypes.c_uint64 * 34)()
                    self.registers(thread, self.GET_REGISTERS, values)
                    at = values[self.counter] - self.behind
                    mapped = mapped or [
                        (int(start, 16), int(end, 16), int(words[2], 16))
                        for words in (line.split(maxsplit=5) for line in Path(f"/proc/{process}/maps").read_text().splitlines())
                        if words[-1] == str(image) for start, end in [words[0].split("-")]]
                    place = next((at - start + offset for start, end, offset in mapped if start <= at < end), None)
                    if place not in places:
                        raise Unable(f"a breakpoint at {at:#x} is none of ours")
                    reached.add(place)
                    os.pwrite(memory, original[place:place + len(self.breakpoint)], at)
                    values[self.counter] = at
                    self.registers(thread, self.SET_REGISTERS, values)
                elif stop != signal.SIGSTOP and not status >> 16:
                    passed_on = stop
                self.call(self.CONTINUE, thread, 0, passed_on)
        finally:
            signal.alarm(0)
            if memory is not None:
                os.close(memory)


def functions(library):
    """The names of the functions of a 64-bit ELF file, by their offsets in it."""
    data = library.read_bytes()
    start, count = struct.unpack_from("<Q", data, 0x28)[0], struct.unpack_from("<H", data, 0x3C)[0]
    sections = [struct.unpack_from("<IIQQQQIIQQ", data, start + 64 * i) for i in range(count)]
    found = {}
    for _, kind, _, _, offset, size, link, *_ in sections:
        if kind != 2:  # the table of all symbols
            continue
        names = sections[link][4]
        for name, info, _, index, value, _ in struct.iter_unpack("<IBBHQQ", data[offset:offset + size]):
            if info & 15 in (2, 10) and 0 < index < count and sections[index][2] & 4:  # A function that lies in code.
                end = data.index(b"\0", names + name)
                found.setdefault(value - sections[index][3] + sections[index][4], set()).add(data[names + name:end].decode())
    if not found:
        raise Unable("the library has no names of functions")
    return found


def record(library, package):
    """The names of the functions that run in a start."""
    with tempfile.TemporaryDirectory(prefix="quixote-start-") as folder:
        folder = Path(folder).resolve()
        write, read = statements(folder)
        environment = {"PATH": os.environ.get("PATH", "")}
        if package:
            copy = folder / "quixote"
            copy.mkdir()
            for source in package.glob("*.py"):
                (copy / source.name).symlink_to(source.resolve())
            image = copy / library.name
            environment |= {"PYTHONPATH": str(folder), "PYTHONDONTWRITEBYTECODE": "1"}
            command = [sys.executable, "-S", "-P", "-c", PROGRAM, str(folder)]
            write, calls = [*command, "write", *write], [[*command, "read", *read]]
        else:
            image = folder / library.name
            command = [str(image), "--threads", "1", "--temp-directory", str(folder)]
            write, calls = [*command, *write], [[*command, *read], *([*command, "--format", name, read[2]] for name in ("csv", "jsonl"))]
        image.symlink_to(library.resolve())
        written = subprocess.run(write, env=environment, capture_output=True, text=True)
        if written.returncode:
            raise Unable(f"the {'package' if package else 'program'} does not work here: " + written.stderr.strip()[-500:])
        places = functions(library)
        reached = set().union(*(Tracer().run(call, environment, image, places, library) for call in calls))
        if not reached:
            raise Unable("no function of the library has run")
        return sorted(set().union(*(places[place] for place in reached)))


def members(archive):
    """The names and the contents of the files in an archive. It also has the time of each, which is another one after each build."""
    data, at = archive.read_bytes(), 8
    while at < len(data):
        name, size = data[at:at + 16], int(data[at + 48:at + 58])
        yield name + data[at + 60:at + 60 + size]
        at += 60 + size + size % 2


def sections_of(objdump, inputs, names):
    """The sections that have these functions. For a constructor, its name can be another one than that of the function."""
    names, found = set(names), set()
    table = subprocess.run([objdump, "-tw", *inputs], capture_output=True, text=True, check=True).stdout
    for line in table.splitlines():
        rest, _, name = line.rpartition(" ")
        if name in names:
            found.update(word for word in rest.split() if word.startswith(".text.") and not word.startswith((".text.hot.", ".text.startup")))
    return sorted(found)


def main():
    objcopy, objdump, package, *command = sys.argv[1:]
    package = None if package == "-" else Path(package)
    # A release has no names of functions. The first link keeps them, to find the functions.
    subprocess.run([word for word in command if word not in ("-s", "-Wl,-s", "-Wl,--strip-all")], check=True)
    began = time.monotonic()
    library = Path(command[command.index("-o") + 1])
    inputs = [word for word in command if word.endswith((".o", ".a")) and Path(word).is_file()]
    # The wheels of all Python versions come from one folder, and only the binding differs. They get the same order.
    key = hashlib.sha256(Path(__file__).read_bytes())
    for word in inputs:
        if word.endswith(".a") and "nanobind" not in word:
            for member in members(Path(word)):
                key.update(member)
        elif not package:
            key.update(Path(word).read_bytes())
    known = library.parent / ("start_functions.txt" if package else "start_functions_program.txt")
    first, *names = (known.read_text().splitlines() if known.is_file() else None) or [""]
    if first != key.hexdigest():
        names = record(library, package)
        known.write_text("\n".join([key.hexdigest(), *names]) + "\n")
    with tempfile.TemporaryDirectory(prefix="start-", dir=library.parent) as folder:
        folder = Path(folder)
        renames = folder / "renames"
        found = sections_of(objdump, inputs, names)
        if not found:
            raise Unable("none of the functions has a section of its own")
        renames.write_text("".join(f"--rename-section {name}=.text.hot.{name[6:]}\n" for name in found))
        copies = {word: str(folder / f"{i}-{Path(word).name}") for i, word in enumerate(inputs)}
        with concurrent.futures.ThreadPoolExecutor() as threads:
            list(threads.map(lambda word: subprocess.run([objcopy, f"@{renames}", word, copies[word]], check=True), inputs))
        again = [copies.get(word, word) for word in command if not word.startswith("-Wl,--dependency-file=")]
        again[again.index("-o") + 1] = str(folder / library.name)
        if any(word in ("-fuse-ld=mold", "-fuse-ld=lld") for word in command):
            again.append("-Wl,-z,keep-text-section-prefix")  # GNU ld keeps these sections together by itself.
        subprocess.run(again, check=True)
        os.replace(folder / library.name, library)
    how = "the list was there" if first == key.hexdigest() else "recorded"
    print(f"{len(names)} functions of a start lie side by side ({how}, {time.monotonic() - began:.1f} s)")


if __name__ == "__main__":
    try:
        main()
    except Unable as error:
        sys.exit(f"link_start_first.py: {error}")
