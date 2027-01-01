"""Writes src/letter_case.inc, the letters that upper(), lower() and initcap() change, from UnicodeData.txt.

    python scripts/make_letter_case.py UnicodeData.txt

It takes the simple mappings: one character for one, without a look at the characters beside it. For another version, change
VERSION and SHA256 here, and the hashes in third_party/provenance.json.
"""
import hashlib
import pathlib
import sys

VERSION = "15.0.0"
SOURCE = f"https://www.unicode.org/Public/{VERSION}/ucd/UnicodeData.txt"
SHA256 = "806e9aed65037197f1ec85e12be6e8cd870fc5608b4de0fffd990f689f376a73"


def ranges(letters: dict[int, int]) -> list[list[int]]:
    """First, last, step and what to add. The letters of a range lie one or two apart."""
    found: list[list[int]] = []
    for letter, other in sorted(letters.items()):
        first, last, step, delta = found[-1] if found else (0, 0, 0, 0)
        if found and delta == other - letter and letter - last in ((step,) if step else (1, 2)):
            found[-1] = [first, letter, letter - last, delta]
        else:
            found.append([letter, letter, 0, other - letter])
    return found


def main() -> None:
    data = pathlib.Path(sys.argv[1]).read_bytes()
    if hashlib.sha256(data).hexdigest() != SHA256:
        sys.exit(f"this is not {SOURCE}")
    fields = [line.split(";") for line in data.decode().splitlines()]
    text = "// SPDX-License-Identifier: Unicode-3.0\n// The simple mappings of Unicode %s, written by scripts/make_letter_case.py.\n// %s\n" % (VERSION, SOURCE)
    for name, column in (("kUpperCase", 12), ("kLowerCase", 13), ("kTitleCase", 14)):
        text += f"static constexpr CaseRange {name}[]{{\n"
        for first, last, step, delta in ranges({int(f[0], 16): int(f[column], 16) for f in fields if f[column] not in ("", f[0])}):
            text += f"  {{0x{first:04x}, 0x{last:04x}, {step or 1}, {delta}}},\n"
        text += "};\n"
    (pathlib.Path(__file__).parent.parent / "src" / "letter_case.inc").write_text(text)


if __name__ == "__main__":
    main()
