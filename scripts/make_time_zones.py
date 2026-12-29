"""Writes src/time_zones.inc, the rules of all time zones, from the archive that IANA publishes.

    python scripts/make_time_zones.py tzdata2026f.tar.gz

It needs awk and zic, the compiler of the archive's own language, which comes with the C library. Every zone gets the whole
history that IANA has for it. By itself the archive gives Amsterdam that of Brussels before 1970, and leaves the rest to who
builds from it. For another version, change VERSION and SHA256 here, and the hashes in third_party/provenance.json.
"""
import hashlib
import pathlib
import re
import struct
import subprocess
import sys
import tarfile
import tempfile

VERSION = "2026f"
SOURCE = f"https://data.iana.org/time-zones/releases/tzdata{VERSION}.tar.gz"
SHA256 = "01b4a91cec5167ed48c11e8ab78f2048cead78ce94b0cafcad0ae8c5a3044d3d"
FILES = "africa antarctica asia australasia europe northamerica southamerica etcetera factory backward backzone".split()


def compile_zones(archive: pathlib.Path, folder: pathlib.Path) -> pathlib.Path:
    with tarfile.open(archive) as files:
        files.extractall(folder / "data", filter="data")
    # Of the three forms that this script of the archive knows, "main" gives some old names another history than the new ones.
    options = ["DATAFORM=vanguard", "PACKRATDATA=backzone", "PACKRATLIST=zone.tab"]
    command = ["awk", *(word for option in options for word in ("-v", option)), "-f", "ziguard.awk", *FILES]
    (folder / "zones").write_bytes(subprocess.run(command, cwd=folder / "data", check=True, capture_output=True).stdout)
    subprocess.run(["zic", "-b", "slim", "-d", folder / "compiled", folder / "zones"], check=True)
    return folder / "compiled"


def read_zone(data: bytes) -> tuple[int, tuple[tuple[int, int], ...], str]:
    """The first offset, the changes with the offset after each, and the rule for the time after the last one."""
    def counts(at: int) -> tuple[int, ...]:
        return struct.unpack(">6l", data[at + 20 : at + 44])

    # The first half is for 32 bits and has nothing in this form.
    utc, standard, leaps, times, types, letters = counts(0)
    at = 44 + 5 * times + 6 * types + letters + 8 * leaps + standard + utc
    utc, standard, leaps, times, types, letters = counts(at)
    at += 44
    instants = struct.unpack(f">{times}q", data[at : at + 8 * times])
    places = data[at + 8 * times : at + 9 * times]
    at += 9 * times
    offsets = [struct.unpack(">l", data[at + 6 * i : at + 6 * i + 4])[0] for i in range(types)]
    at += 6 * types + letters + 12 * leaps + standard + utc
    changes: list[tuple[int, int]] = []
    last = offsets[0]
    for instant, place in zip(instants, places):
        if offsets[place] != last:  # Others change only the letters, or whether it counts as summer time.
            last = offsets[place]
            changes.append((instant, last))
    rule = data[at + 1 : -1].decode()
    # The rule holds from the last entry on, also if nothing changes there: Lithuania had no summer time before 2003.
    if instants and read_rule(rule) and (not changes or instants[-1] > changes[-1][0]):
        changes.append((instants[-1], last))
    return offsets[0], tuple(changes), rule


def seconds(text: str) -> int:
    parts = [int(part) for part in text.lstrip("+-").split(":")] + [0, 0]
    return (3600 * parts[0] + 60 * parts[1] + parts[2]) * (-1 if text.startswith("-") else 1)


def read_rule(text: str) -> str | None:
    """A rule such as EST5EDT,M3.2.0,M11.1.0 in numbers: the offsets, and month, week, day and second of both changes."""
    name = r"(?:<[^>]+>|[A-Za-z]+)"
    match = re.fullmatch(rf"{name}([-+0-9:]+)(?:{name}([-+0-9:]*),(.+),(.+))?", text)
    assert match, text
    if not match[3]:
        return None
    offset = -seconds(match[1])
    summer = -seconds(match[2]) if match[2] else offset + 3600
    turns = []
    for turn in (match[3], match[4]):
        month, week, day, time = re.fullmatch(r"M(\d+)\.(\d)\.(\d)(?:/([-+0-9:]+))?", turn).groups()
        turns.append(f"{{{month}, {week}, {day}, {seconds(time or '2')}}}")
    return f"{{{offset}, {summer}, {turns[0]}, {turns[1]}}}"


def lines(values: list) -> str:
    text, line = "", " "
    for value in map(str, values):
        if len(line) + len(value) > 122:
            text += line + "\n"
            line = " "
        line += f" {value},"
    return text + line + "\n"


def main() -> None:
    archive = pathlib.Path(sys.argv[1])
    if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256:
        sys.exit(f"this is not {SOURCE}")
    with tempfile.TemporaryDirectory() as folder:
        root = compile_zones(archive, pathlib.Path(folder))
        names = {str(path.relative_to(root)): read_zone(path.read_bytes()) for path in root.rglob("*") if path.is_file()}
    zones = sorted(set(names.values()))
    offsets = sorted({offset for first, changes, _ in zones for offset in (first, *(o for _, o in changes))})
    rules = sorted({rule for _, _, text in zones if (rule := read_rule(text))})
    gaps, after, table = [], [], []
    for first, changes, text in zones:
        rule = read_rule(text)
        begin = changes[0][0] if changes else 0
        table.append(f"{{{begin}, {len(gaps)}, {len(changes)}, {offsets.index(first)}, {rules.index(rule) if rule else -1}}}")
        for (instant, offset), before in zip(changes, [begin, *(at for at, _ in changes)]):
            assert instant - before < 2**32
            gaps.append(instant - before)
            after.append(offsets.index(offset))
    text = f"""// The time zones of IANA, version {VERSION}, which are in the public domain. Written by scripts/make_time_zones.py.
// {SOURCE}
static constexpr char kTimeZoneVersion[] = "{VERSION}";
"""
    for declaration, values in {
        "// Seconds east of UTC.\nstatic constexpr int32_t kOffsets": offsets,
        "// The offsets of winter and summer, and when each year summer begins and ends: month, week, day of the week, second.\n"
        "static constexpr YearlyRule kRules": rules,
        "// The first change, its place in the arrays below, how many changes there are, the offset before, and the rule after them or -1.\n"
        "static constexpr ZoneData kZones": table,
        "// The seconds since the change before it, or zero for the first one of a zone.\n"
        "static constexpr uint32_t kGaps": gaps,
        "// The offset after each change.\nstatic constexpr uint16_t kOffsetsAfter": after,
        "// Sorted by their lower case.\n"
        "static constexpr ZoneName kNames": [f'{{"{name}", {zones.index(names[name])}}}' for name in sorted(names, key=str.lower)],
    }.items():
        text += f"{declaration}[]{{\n{lines(values)}}};\n"
    (pathlib.Path(__file__).parent.parent / "src" / "time_zones.inc").write_text(text)
    print(f"{len(names)} names, {len(zones)} zones, {len(gaps)} changes, {len(offsets)} offsets, {len(rules)} rules")


if __name__ == "__main__":
    main()
