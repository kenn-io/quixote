"""Casts of text to integers and decimals, against exact arithmetic in Python."""

import random
import re
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe

NUMBER = re.compile(r"[ \t\n\r\v\f]*([-+]?)([0-9]*)(?:(\.)([0-9]*))?(?:[eE]([-+]?[0-9]+))?[ \t\n\r\v\f]*")
INTEGERS = {"TINYINT": (-(2**7), 2**7 - 1), "INTEGER": (-(2**31), 2**31 - 1), "BIGINT": (-(2**63), 2**63 - 1), "UBIGINT": (0, 2**64 - 1)}
DECIMALS = {"DECIMAL(4, 1)": (4, 1), "DECIMAL(18, 4)": (18, 4), "DECIMAL(18, 18)": (18, 18), "DECIMAL(38, 10)": (38, 10)}


def expected(text, type_name):
    match = NUMBER.fullmatch(text)
    if not match or not (match[2] or match[4]):
        return None
    sign, whole, point, fraction, exponent = match.groups()
    scale = DECIMALS[type_name][1] if type_name in DECIMALS else 0
    power = int(exponent or 0)
    if not -32768 <= power <= 32767:
        return None
    scaled = int(whole + (fraction or ""))
    shift = power + scale - len(fraction or "")
    if scaled and shift > 40:
        return None
    # Halves are rounded away from zero.
    scaled = scaled * 10 ** min(shift, 40) if shift >= 0 else (scaled * 2 + 10 ** min(-shift, 100)) // (2 * 10 ** min(-shift, 100))
    if sign == "-":
        scaled = -scaled
    if type_name in DECIMALS:
        return Decimal(f"{scaled}e-{scale}") if abs(scaled) < 10 ** DECIMALS[type_name][0] else None
    low, high = INTEGERS[type_name]
    # -0 is a number without a sign, but -0.4 is not.
    if low == 0 and sign == "-" and (point or exponent or scaled):
        return None
    return scaled if low <= scaled <= high else None


def texts():
    rng = random.Random(20261226)

    def digits(count):
        return "".join(rng.choices("0123456789", k=count)) if rng.random() < 0.8 else rng.choice("09") * count

    # Eight digits are read at once, and a result of up to 18 is computed on the way.
    lengths = [0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 18, 19, 20, 24]
    for _ in range(3000):
        text = rng.choice(["", "", "-", "+"]) + digits(rng.choice(lengths))
        if rng.random() < 0.5:
            text += "." + digits(rng.choice([0, 1, 2, 4, 5, 8, 9, 18, 19]))
        if rng.random() < 0.1:
            text += rng.choice("eE") + rng.choice(["", "-", "+"]) + digits(rng.choice([0, 1, 2]))
        if rng.random() < 0.1:
            text = rng.choice([" ", "\t\n"]) + text + rng.choice(["", " "])
        if text and rng.random() < 0.15:
            at = rng.randrange(len(text))
            text = text[:at] + rng.choice([".", "-", " ", "a", "/", ":", "é", "\0", "e", ","]) + text[at + rng.randrange(2) :]
        yield text


EDGES = ["", " ", "-", "+", ".", "-.", "0", "-0", "-0.4", "-0.5", "0.5", ".5", "5.", "12345678", "12345678.", "1234567:", "/2345678", "1.2.3"]
EDGES += ["999999999999999999", "999999999999999999.5", "9223372036854775807", "9223372036854775808", "-9223372036854775808"]
EDGES += ["-9223372036854775809", "18446744073709551615", "18446744073709551616", "127.4", "127.5", "-128.4", "-128.5", "0" * 30 + "7"]


@pytest.mark.parametrize("type_name", [*INTEGERS, *DECIMALS])
def test_text_to_number(type_name):
    source = EDGES + list(texts())
    with qe.Session() as session:
        session.register("t", pa.table({"s": source, "i": range(len(source))}))
        got = pa.table(session.sql(f"SELECT TRY_CAST(s AS {type_name}) AS v FROM t ORDER BY i").collect())["v"].to_pylist()
    want = [expected(text, type_name) for text in source]
    assert [(text, g) for text, g, w in zip(source, got, want) if g != w] == []
    assert sum(value is not None for value in want) > 100
