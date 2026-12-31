"""The colors of Sancho programs in the documentation follow the parser in src/sancho."""
import importlib.metadata
from pathlib import Path
import re
import sys

from pygments.lexers import get_lexer_by_name
from pygments.token import Error, Keyword, Name, Number, Operator, String
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "docs/sancho-lexer"))
from sancho_lexer import SanchoLexer  # noqa: E402

# Every word of the language, each at least once in a place where it is one.
ALL_WORDS = """\
use bars from "bars.sancho"
let NY = "America/New_York"
parameter much : float = 2.0
function middle(a, b) = (a + b) / 2

input quotes
  series sym : text
  time ts : instant
  order number : int
  key id : int
  day : date in NY
  bid : decimal(12, 4)?
  clock : time_of_day
  open : bool
  known ts + 2 h
  define low = least(bid, 1)
  measure total = sum(bid)

table spans(T, wait = 5 min): each group of T by sym, time start = floor(ts, wait) split when ts - prior(ts) > wait
  where bid is present and not open or bid is missing
  let recent = last up to 3 rows of this
  let still = quotes of sym valid from ts - 1 h through ts for up to 2 h
  gap : duration = 1 ns + 1 us + 1 ms + 1 s
  step : period = 1 day
  keep all except bid
  expect bid from 1 before 9 if true else false
  having count(distinct bid within all) > 1
  sort by start down
  first 1 row for each sym
  keep only sym

table a: each row of quotes or spans, t from ts through ts every 1 min
  x = last(quotes of sym after ts - 1 h known by ts).bid otherwise 0
  y = last(quotes of sym at ts).bid same as x
  z = sum(next 2 rows of x) + max(history of x where sym like "A%" and x in (1, 2))
  hindsight late = floor(day, 1 week) - 2 days - 2 weeks - 1 month - 2 months - 1 quarter - 2 quarters - 1 year - 2 years

table b: each pair of a as l, a as r

table c: one group of b
"""
SHOWN = {Name.Attribute: "column", Name.Class: "table", Name.Function: "function", Name.Label: "option", Name.Builtin.Pseudo: "word",
         Number.Duration: "length", Keyword.Type: "type", Keyword.Role: "role", Keyword.Time: "time", Keyword.Hindsight: "hindsight",
         Keyword.Missing: "missing", Keyword.Declaration: "row"}


def show(program: str) -> str:
    """The program, with the category of each word that is not just a name."""
    return "".join(f"{SHOWN.get(category, 'word')}<{text}>" if category in SHOWN or category in Keyword or category is Operator.Word else text
                   for category, text in SanchoLexer(ensurenl=False, stripnl=False).get_tokens(program))


@pytest.mark.parametrize(("program", "shown"), [
    # Words of the language are names of columns, and the other way around.
    ("input t\n  time at : instant\n  time : int?\n  last : text\n  key at, last",
     "row<input> table<t>\n  role<time> column<at> : type<instant>\n  column<time> : type<int>missing<?>\n  column<last> : type<text>\n  role<key> at, last"),
    ("table u: each row of t\n  first = last\n  down  = last(at)\n  let rows = last 3 rows of this\n  first 3 rows",
     "row<table> table<u>: row<each row of> t\n  column<first> = last\n  column<down>  = function<last>(at)\n"
     "  word<let> column<rows> = word<last> 3 word<rows> word<of> word<this>\n  word<first> 3 word<rows>"),
    ("table u: one group of t\n  min = min(last where at from 5 min before 2 h)\n  sort by down down, at",
     "row<table> table<u>: row<one group of> t\n  column<min> = function<min>(last word<where> at time<from> length<5 min> time<before> length<2 h>)\n"
     "  word<sort> word<by> down word<down>, at"),
    # What may look ahead, and what may not.
    ("hindsight table u: each group of t by sym, day = date(at, Z)\n  hindsight then = first(t of (a, b) at at known by at + 5min).x\n  hindsight = 1",
     "hindsight<hindsight> row<table> table<u>: row<each group of> t row<by> sym, column<day> = function<date>(at, Z)\n"
     "  hindsight<hindsight> column<then> = function<first>(t word<of> (a, b) time<at> at time<known by> at + length<5min>).x\n  column<hindsight> = 1"),
    # `valid` is a word only between rows and the beginning of a cut.
    ("table u: each row of t\n  let valid = q of k valid from valid through at for up to 4 min\n  x = first(valid.for)",
     "row<table> table<u>: row<each row of> t\n  word<let> column<valid> = q word<of> k time<valid from> valid time<through> at time<for up to> length<4 min>\n"
     "  column<x> = function<first>(valid.for)"),
    # A line that is indented by four spaces belongs to the one above.
    ("table u: each row of t\n  x = mean(price,\n    weight: size) otherwise 0  -- not this",
     "row<table> table<u>: row<each row of> t\n  column<x> = function<mean>(price,\n    option<weight>: size) missing<otherwise> 0  -- not this"),
])
def test_a_word_is_shown_as_what_it_is_in_its_place(program: str, shown: str):
    assert show(program) == shown


def test_what_is_not_in_the_language_is_an_error_and_the_rest_keeps_its_colors():
    tokens = list(SanchoLexer(ensurenl=False).get_tokens("table u: each row of t\n  a = 'x'; b\n  c = \"a\\\"b\" \"open"))
    assert [text for category, text in tokens if category is Error] == ["'", "'", ";", '"']
    assert (String.Escape, '\\"') in tokens and (Name.Attribute, "c") in tokens


def _programs() -> list:
    found = [pytest.param(path.read_text(encoding="utf-8"), False, id=path.name) for path in sorted((ROOT / "examples/sancho").glob("**/*.sancho"))]
    for path in sorted((ROOT / "tests/sancho").glob("*.test")):
        blocks = re.finditer(r"^program( error.*)?\n(.*?)^----$", path.read_text(encoding="utf-8"), re.MULTILINE | re.DOTALL)
        found += [pytest.param(m[2], bool(m[1]), id=f"{path.stem}-{i}") for i, m in enumerate(blocks, 1)]
    return [pytest.param(ALL_WORDS, False, id="all words"), *found]


@pytest.mark.parametrize(("program", "refused"), _programs())
def test_every_program_of_the_repository_is_read_whole(program: str, refused: bool):
    tokens = list(SanchoLexer(ensurenl=False, stripnl=False).get_tokens(program))
    assert "".join(text for _, text in tokens) == program
    assert refused or not [text for category, text in tokens if category is Error]


def test_the_words_are_those_of_the_parser():
    header = (ROOT / "src/sancho/words.h").read_text(encoding="utf-8")
    lists = dict(re.findall(r"auto (k\w+) = std::to_array<std::string_view>\(\{(.*?)\}\)", header, re.DOTALL))
    # The lexer shows whatever stands before a bracket as a function.
    parser = {word for name, words in lists.items() if not name.startswith("kFunctions") for word in re.findall(r'"(\w+)"', words)}
    shown = re.findall(r"(?:word|row|role|time|hindsight|missing|type|length)<([^>]+)>", show(ALL_WORDS))
    assert {word for text in shown for word in re.findall(r"[a-z_]+", text)} == parser


def test_the_documentation_build_finds_the_lexer():
    try:
        importlib.metadata.version("quixote-sancho-lexer")
    except importlib.metadata.PackageNotFoundError:
        pytest.skip("the dependency group docs is not installed")
    assert type(get_lexer_by_name("sancho")).__name__ == "SanchoLexer"
