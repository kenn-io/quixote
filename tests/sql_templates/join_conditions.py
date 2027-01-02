"""Joins on conditions without equal keys, or with more than those. Some columns have NULLs, and some have none. The numbers on
both sides have one type or two."""

T = [(0, 1, 10), (1, 1, 20), (2, 2, 30), (3, 2, None), (4, 3, 50), (5, None, 60)]
U = [(0, 1, 15, 1), (1, 2, 200, 2), (2, 2, 40, 4), (3, 5, None, 0), (4, None, 7, 3)]
# The types of `l`, and of `w` and `x`. Numbers that are not whole have a half.
TYPES = {"integers": ("BIGINT", "BIGINT"), "decimals": ("INTEGER", "DECIMAL(6, 2)"), "doubles": ("TINYINT", "DOUBLE")}
# `id`, `no` and `x` have no NULL.
CONDITIONS = ["v < w", "true", "false", "NULL", "k = l OR v = w", "k < l AND w > 20", "v > 20", "w > 20", "v > 20 AND w > 20",
              "k <> l AND v + w > 50", "k IS NOT DISTINCT FROM l", "k BETWEEN l AND w", "k IS DISTINCT FROM l AND v <= w", "v <> w OR k = l",
              "NOT (v <= w) OR w IS NULL", "id < x", "id <= x AND v <> w", "id <> x AND k <= l", "id BETWEEN l AND x", "w BETWEEN k AND v",
              "x < id OR w >= v", "x <= id AND w <> v", "NOT (x < k) OR w IS DISTINCT FROM v"]


def write(file):
    file.table("t", {"id": "BIGINT", "k": "BIGINT", "v": "BIGINT"}, T)
    for name, (key, number) in TYPES.items():
        half = 0 if number == "BIGINT" else 0.5
        file.table(name, {"no": "BIGINT", "l": key, "w": number, "x": number}, [(no, l, w and w + half, x + half) for no, l, w, x in U])
    file.statement("CREATE TABLE nothing AS SELECT * FROM integers WHERE no > 9")
    joins = ["t, {} WHERE", *(f"t {kind} JOIN {{}} ON" for kind in ("LEFT", "RIGHT", "FULL", "SEMI", "ANTI"))]
    for one in file.all(join=joins, right=[*TYPES, "nothing"], condition=CONDITIONS):
        file.query(f"SELECT * FROM {one['join'].format(one['right'])} {one['condition']}")


FILES = {"without_equal_keys": write}
