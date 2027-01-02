"""`names.compare` resolves every name in a Sancho program and rejects a core that points to a neighbor."""
import copy
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "tests") not in sys.path:
    sys.path.insert(0, str(ROOT / "tests"))

from sancho_slow import names  # noqa: E402


PROGRAM = """\
let bump = 10
parameter mult : int = 3

input trades
  series sym : text
  time ts : instant
  a : int
  b : int

input quotes
  series sym : text
  time ts : instant
  bid : int
  ask : int

table whole: one group of trades
  lo = min(a)
  hi = max(b)

table result: each row of trades
  first_line = a + bump
  second_line = b + mult
  from_line = first_line * 2
  one_found = last(quotes of sym through ts).bid
  many_found = sum((quotes of sym as q through ts where q.bid > a).ask)
  from_whole = whole.hi
"""

CORE = [
    {
        "name": "trades",
        "kind": "input",
        "columns": [
            {"name": "sym", "type": "text", "optional": False},
            {"name": "ts", "type": "instant", "optional": False},
            {"name": "a", "type": "int", "optional": False},
            {"name": "b", "type": "int", "optional": False},
        ],
    },
    {
        "name": "quotes",
        "kind": "input",
        "columns": [
            {"name": "sym", "type": "text", "optional": False},
            {"name": "ts", "type": "instant", "optional": False},
            {"name": "bid", "type": "int", "optional": False},
            {"name": "ask", "type": "int", "optional": False},
        ],
    },
    {
        "name": "whole",
        "kind": "one",
        "source": 0,
        "steps": [
            {"value": {"op": "min", "type": "int", "optional": False, "parts": [{"op": "source", "type": "int", "optional": False, "column": 2}]}},
            {"value": {"op": "max", "type": "int", "optional": False, "parts": [{"op": "source", "type": "int", "optional": False, "column": 3}]}},
        ],
        "columns": [
            {"name": "lo", "value": {"op": "step", "type": "int", "optional": False, "step": 0}},
            {"name": "hi", "value": {"op": "step", "type": "int", "optional": False, "step": 1}},
        ],
    },
    {
        "name": "result",
        "kind": "rows",
        "source": 0,
        "steps": [
            {"value": {"op": "+", "type": "int", "optional": False, "parts": [{"op": "source", "type": "int", "optional": False, "column": 2}, {"op": "literal", "type": "int", "optional": False, "text": "10"}]}},
            {"value": {"op": "+", "type": "int", "optional": False, "parts": [{"op": "source", "type": "int", "optional": False, "column": 3}, {"op": "literal", "type": "int", "optional": False, "text": "3"}]}},
            {"value": {"op": "*", "type": "int", "optional": False, "parts": [{"op": "step", "type": "int", "optional": False, "step": 0}, {"op": "literal", "type": "int", "optional": False, "text": "2"}]}},
            {"lookup": {"table": 1, "by": "series", "keys": [{"op": "source", "type": "text", "optional": False, "column": 0}], "cut": [["through", {"op": "source", "type": "instant", "optional": False, "column": 1}]]}},
            {"value": {"op": "found", "type": "int", "optional": True, "step": 3, "column": 2}},
            {
                "lookup": {
                    "table": 1,
                    "by": "series",
                    "many": True,
                    "keys": [{"op": "source", "type": "text", "optional": False, "column": 0}],
                    "cut": [["through", {"op": "source", "type": "instant", "optional": False, "column": 1}]],
                    "where": {
                        "op": ">",
                        "type": "bool",
                        "optional": False,
                        "parts": [
                            {"op": "found", "type": "int", "optional": False, "step": 5, "column": 2},
                            {"op": "source", "type": "int", "optional": False, "column": 2},
                        ],
                    },
                }
            },
            {"value": {"op": "sum", "type": "int", "optional": False, "along": "rows of step", "step": 5, "parts": [{"op": "found", "type": "int", "optional": False, "step": 5, "column": 3}]}},
            {"lookup": {"table": 2, "by": "key", "keys": [], "cut": []}},
            {"value": {"op": "found", "type": "int", "optional": False, "step": 7, "column": 1}},
        ],
        "columns": [
            {"name": "sym", "value": {"op": "source", "type": "text", "optional": False, "column": 0}},
            {"name": "ts", "value": {"op": "source", "type": "instant", "optional": False, "column": 1}},
            {"name": "first_line", "value": {"op": "step", "type": "int", "optional": False, "step": 0}},
            {"name": "second_line", "value": {"op": "step", "type": "int", "optional": False, "step": 1}},
            {"name": "from_line", "value": {"op": "step", "type": "int", "optional": False, "step": 2}},
            {"name": "one_found", "value": {"op": "step", "type": "int", "optional": True, "step": 4}},
            {"name": "many_found", "value": {"op": "step", "type": "int", "optional": False, "step": 6}},
            {"name": "from_whole", "value": {"op": "step", "type": "int", "optional": False, "step": 8}},
        ],
    },
]


def test_clean_program_matches():
    names.compare(PROGRAM, CORE)


@pytest.mark.parametrize(
    "kind, mutate",
    [
        ("source_column", lambda c: c[3]["steps"][0]["value"]["parts"][0].__setitem__("column", 3)),
        ("line_above", lambda c: c[3]["steps"][2]["value"]["parts"][0].__setitem__("step", 1)),
        ("let_constant", lambda c: c[3]["steps"][0]["value"]["parts"][1].__setitem__("text", "3")),
        ("parameter_constant", lambda c: c[3]["steps"][1]["value"]["parts"][1].__setitem__("text", "10")),
        ("single_row_lookup", lambda c: c[3]["steps"][4]["value"].__setitem__("column", 3)),
        ("many_rows_lookup", lambda c: c[3]["steps"][6]["value"]["parts"][0].__setitem__("column", 2)),
        ("condition_row_alias", lambda c: c[3]["steps"][5]["lookup"]["where"]["parts"][0].__setitem__("column", 3)),
        ("single_row_table", lambda c: c[3]["steps"][8]["value"].__setitem__("column", 0)),
    ],
)
def test_rejects_neighbor_for_each_kind_of_name(kind, mutate):
    broken = copy.deepcopy(CORE)
    mutate(broken)
    with pytest.raises(names.Differs):
        names.compare(PROGRAM, broken)
