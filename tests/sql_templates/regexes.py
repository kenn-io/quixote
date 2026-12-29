"""Regular expressions over many texts: regexp_matches, regexp_extract and regexp_replace, against DuckDB. One line has the answers of all rows."""
import itertools
import re

LETTERS = ["a", "b", "c", "x", "A", "K", "k", "\u212a", "s", "\u017f", "0", "7", " ", "\n", "_", "-", ".", "é", "É", "и", "ß", "😀", "\t"]


def written(text):
    """A text in SQL. An empty line would end the test, and a file cannot have a NUL."""
    if text is None:
        return "NULL"
    parts = re.split("([\n\r\0])", text)
    return " || ".join(f"chr({ord(p)})" if p in ("\n", "\r", "\0") else f"'{p}'" for p in parts if p or len(parts) == 1) if text else "''"


def table(file, name, texts):
    file.statement(f"CREATE TABLE {name} (i BIGINT, s VARCHAR)")
    file.statement(f"INSERT INTO {name} VALUES\n  " + ",\n  ".join(f"({i}, {written(s)})" for i, s in enumerate(texts)))


def ask(file, name, pattern, rewrite="-", group=0):
    pattern = pattern.replace("\n", r"\n").replace("${", "(?:$){")  # ${ is a loop in a test file.
    calls = {"m": f"regexp_matches(s, '{pattern}')::VARCHAR", "e": f"regexp_extract(s, '{pattern}', {group})",
             "r": f"regexp_replace(s, '{pattern}', '{rewrite}')", "g": f"regexp_replace(s, '{pattern}', '{rewrite}', 'g')",
             # Of a text that the query computes, beside another one.
             "c": f"regexp_replace(s || 'b', '{pattern}', '{rewrite}', 'g') || replace(s, 'a', 'bb')"}
    # As plain text a pattern has no groups.
    options = file.random.choice(["i", "s", "is", "ic", "sn", *(["l", "il", "ls"] if not group and "\\" not in rewrite else [])])
    calls["o"] = f"regexp_replace(s, '{pattern}', '{rewrite}', 'g{options}') || regexp_matches(s, '{pattern}', '{options}') || regexp_extract(s, '{pattern}', {group}, '{options}')"
    # Now and then without some rows, so that the others are not beside each other.
    where = file.random.choice(["", "", " WHERE i % 5 <> 2", " WHERE i % 7 = 3"])
    file.query(f"SELECT count(*) FILTER (WHERE regexp_matches(s, '{pattern}')) AS n, "
               + ", ".join(f"md5(string_agg(coalesce({call}, 'NULL'), '|' ORDER BY i)) AS {column}" for column, call in calls.items()) + f" FROM {name}{where}")


URL = r"^https?://(?:www\.)?([^/]+)/.*$"
# Patterns with a group that the matcher finds without its general way, and those that only look like them.
CAPTURES = [
    URL, r"^k(?:ey)?:(?:pre-)?([^;]+);.*$", r"^k(?:ey)?:(?:v1)?=(?:pre-)?([^;]+);.*$", r"^k(?:ey)?ey:(?:pre-)?([^;]+);.*$", r"^key:(?:pre-;)?([^;]+);.*$",
    r"^key:(?:pre-)??([^;]+);.*$", r"^key:(?:pre-)?([^;雪]+);.*$", r"^key:(?:pre-)?([^;]+);[^!]*$", r"^key:(?:pre-)?([^;]+);(?m:.*$)", r"(?i)^key:(?:pre-)?([^;]+);.*$",
    *(flags + r"^id:(?:pre-)?([^;]+);.*$" for flags in ("", "(?s)", "(?i)", "(?m)")), r"id:([^;]+);.*$", r"^id:([^;]+);[^;]*$", r"^id:([^|]+)\|.*$", r"^id:(?:pre-)?([^;]+);(.*)$",
    r"^x(a?)(ab)$", r"^x([^,]*)(雪.*)$", r"^x([éa]*)([é;])$", r"^x(?sm:(.*)($))\nz", r"^x(.*)é(.*)$", r"^x(a|ab)([^;]*)", r"^x(?:a(b))?([^,]*),", r"^x(?:a?)*?b(.)(.*)$",
    r"^([^/]+)/.*$", r"^([^/]+)a.*$", r"^(a)+$", r"(a|aa)+", r"([a-z\d]{1,3}?)(\W*)", r"(?m)^([^0-9]*?)$", r"(?m)(^a)+$", r"(?s)(.+?)雪", r"(a)?b", r"(a*)*",
    # Groups that take no part. The search for z runs far past each match, so the matcher indexes the text.
    "(a)|(b)", "(a)?(b)(c)", "((a)|b)+(c)?", "(a)(b)?(c)?(d)?(e)?(f)?(g)?(h)?(i)?", "(a.*z)|(a)", "([ab].*z)|([ab])",
    # Each can only begin with some characters, or, last in the list, with any or none. The Kelvin sign and the long s fold to ASCII letters.
    "([aeiou]+)", r"(\s+)", r"([a-c]|\d)x?", "(é|[xy])+", "([^a-z]+)", "([😀-😂]|b)a*", "(?i)([k-m])", "(?m)^([ab])", "(?m)([ab])$", "(?i)([ks])", "(?i)(s|zz)", "(ab|[cd]e)+",
    r"(\w)(\w)", "(a+?)b", "([^é]b)", "(x*)", "(b|)", r"(?s)(.)\n", "($)", "(?m)(^)"]
WHOLE = [r"^foo", r"(?m)^foo", r"^a*$", r"(?s)^[^/]+/.*$", r"(?:[^雪\S]|[\w-])+", r"[\D_][\s\S]??", "(?i:é|k|σ|[a-c])+", r"\.\+\*\\\n\r\t", "(?:a?)*", "ab{0,2}?|b{1,}", "[a-]x|[-b]", "", "a*"]
# With many texts, the matcher goes on with a table of states.
STATES = ["", "abc", "^abc", "x$", "^$", "é", r"a\nb", "ab|cx", "[a-c]+x", ".*a.*b", "(?s).*a.*b$", "(?i)sk", "(?i)s+k", "(?m)^a", "(?m)b$", "(?m)^$", r"(?m)$\n^a", "(?m)$^", r"(?m)b\n$^",
          "a$|^b", "[ab]*a[ab]{12}", "[ab]*a[ab]{14}c", r"\d+ ", "и+[^a]", "(?i)^k|s$", "[a-c]+x|K$", "(?i)(sk|ab|[xé]7)+", "(?m)^a.*b$", "[a-cx]+ [07]", "и|😀.*a"]
# A \b lies between one of A-Z, a-z, 0-9 and _, and anything else. Other letters, such as é, are not part of a word.
WORDS = [r"\b", r"\ba", r"a\b", r"\bab\b", r"\b\w+\b", r"\bé", r"é\b", r"a\bé", r"\b7\b", r"_\b", r"(?i)\bAB\b", r"\b\b", r"(\b)a", r"(?m)^\b", r"\b$", r"^\ba", r"\b^a", r"\bab|\b7",
         r".*\ba\b.*", r"\W\b\w", r"(\ba| )+\b", r"[a-c]*\b[a-c]", r"(?m)\n\b", r"\b(\w+)\b.*\b\w+$", r"\bcx", r"\b*a", r"(\b){2}a", r"a\b?"]
REFUSED = {
    "unexpected closing parenthesis": ["a)"], "unclosed group": ["(a", "("], "unexpected end of pattern": ["a\\", "["], "nothing to repeat": ["*a", "a**", "(a)?{2}", "a|+"],
    "expected a repeat count": ["a{", "a{x}"], "invalid repeat range": ["a{9,1}", "a{1", "a{1,2"], "repeat count exceeds 1000": ["a{1001}", "a{1,1001}"],
    "pattern backreferences are unsupported": [r"(a)\1"], "unsupported escape": [r"\p{L}", r"\B", r"a\Bb", r"[\b]"], "invalid character class range": ["[b-a]"],
    "POSIX character classes are unsupported": ["[[:alpha:]]"], "unsupported group, flag or lookaround": ["(?=a)", "(?<=a)", "(?<!a)", "(?x:a)"],
    "nesting exceeds 64 groups": ["(" * 65 + "a" + ")" * 65], "invalid regular expression": ["(?:a{1000}){1000}", "(?:(?:a{100}){100}){100}"], "pattern exceeds 16384 bytes": ["a" * 16385]}


def pattern_of(state, depth=2):
    def literal():
        letter = state.choice(LETTERS)
        return "\\" + letter if letter in ".-" else letter

    def symbol():
        if state.random() < 0.4:
            return state.choice([".", r"\d", r"\w", r"\s", r"\D", r"\W", r"\S"])
        items = state.choices(["a-c", "x", "0-9", "é", "и-я", "A-Z", r"\d", r"\s", "k", "_", r"\-", "😀-😂"], k=state.randint(1, 3))
        return "[" + "^" * (state.random() < 0.3) + "".join(items) + "]"

    def atom():
        kind = state.random()
        if kind < 0.6 or not depth:
            return literal() if state.random() < 0.55 else symbol()
        if kind < 0.9:
            # A group without text comes from the capturing form only. DuckDB finds no match for some patterns with (?:), such as x(?:) in "x".
            inner = pattern_of(state, depth - 1)
            return state.choice(["(", "(?:", "(?i:"] if inner else ["("]) + inner + ")"
        return state.choice("^$")

    def repeated():
        suffix = state.choice(["*", "+", "?", "{2}", "{1,3}", "{0,2}", "{2,}"]) if state.random() < 0.4 else ""
        return atom() + suffix + ("?" if suffix and state.random() < 0.3 else "")

    return "|".join("".join(repeated() for _ in range(state.randint(0, 4))) for _ in range(state.choice([1, 1, 1, 2, 3])))


def groups_of(pattern):
    return len(re.findall(r"(?<!\\)\((?!\?)", re.sub(r"\[[^\]]*\]", "", pattern)))


def captures(file):
    """Short texts around each place where such a pattern can stop."""
    short = [None, "", "a", "b", "ab", "bc", "abc", "abcd", "abcdefghi", "aaab", "abbb", "a\nb", "a雪😀", "12_! \t", "ÉKςC", "😀雪", ".+*\\\n\r\t", "a\0b", "ax\na", "foo\nbar", "bar\nfoo", "aaabbb",
             "aaa/bbb/ccc", "aaa/é/ccc", "aaaa", "xyz", "zzzz", "\n\n", "éa", "aé", "z\u212a", "z\u017f", "xbxaxc", "http://example.com/", "https://www.example.com/a/b/c?x=1&y=2",
             "http://sub.domain.org/path/with/" + "segment/" * 20, "https://www.bücher.de/über/pfad?q=ü", "http://example.com/line1\nline2", "ftp://example.com/path", "no-scheme.example.com/path",
             "prefix http://example.com/path", "http:///empty-host", "https://www./path", "https://example.com", "k:x;", "key:x;", "keyey:xx;z", "KEY:PRE-A;!", "key:pre-雪;a", "key:v1=pre-a;é",
             "k:=x;π", "key:é雪" + "a" * 17 + ";", "key:pre-;x;y", "key:pre-;!", "key:pre-;x\nz", "key:x;雪\nz", "key:pre-abc;!", "key:pr;z", "k:no delimiter", "key:ok;\n", "xab", "xaab", "xaa", "xb",
             "x雪", "xé雪a", "x,雪", "x雪雪", "xé", "xaé", "xé;", "xabc\nz", "xabc\nz\nz", "xabc", "id:pre-abc;x", "id:pre-;y", "id:pr;z", "id:é🙂;α", "id:ñ;x\ny", "id:;", "ID:WORD;", "id:a|b", "id:a;end\nnext",
             "xéé", "x中é😀", "xéa\n", "xab;", "xa💚;\n", "xa", "x", "xab,", "xb,", "x,", "xé,\0", "xabca", "xb🙂", "xaabx"]
    table(file, "short", short)
    # Whole words and vectors, a text that ends in each, and a character of several bytes on either side.
    long = [None, "a" * 200, "a" * 300, "b" * 150 + "a" * 150, "a" * 200 + "z" + "a" * 200, "a" * 126 + "😀" + "a" * 130 + "\n" + "aaaz"]
    for n in (7, 8, 15, 16, 17, 31, 32, 33, 61, 62, 63, 64, 65, 127, 128, 129):
        f = "a" * n
        long += ["id:" + f, f"id:{f};{f}\n", f"id:{f}雪;{f}😀", f"id:{f}\0;{f}", f"id:pre-{f};{f}", f"prefix id:{f}雪;{f}😀", f"id:{f}π;{f}\n", f"id:{f};{f}π\n", f"id:{f}|{f}é\0", f"key:{f}é;{f}é\n"]
    # The first characters of several bytes are decoded one by one, and whole blocks are checked after them.
    ends = ("", "z", "\n", ";", ";" + "z" * 200, "z" * 200 + ";", "z" * 200 + "\n", "z" * 70 + ";" + "é" * 70)
    long += [f"id:a;{('é' + 'y' * gap) * n}{end}" for n in range(8) for gap in (0, 1, 20) for end in ends]
    table(file, "long", long)
    # Lengths rise and fall, so results do and do not fit the storage of earlier ones.
    alphabet = ["a", "b", "c", "e", "x", "k", "K", " ", "7", "\n", "é", "и", "😀", "z", "s", "\u212a", "\u017f"]
    # A prefix of each length up to two vectors, with a part that can be missing.
    widths = (1, 2, 3, 4, 5, 6, 7, 8, 9, 16, 17)
    table(file, "prefixes", [text for w in widths for a in ["a" * w] for text in (
        a[:-1], a + "b:", a + ":;end", a + "bb:pre-é雪" + "x" * 27 + "😀;" + "y" * 63 + "é" + "z" * 65, a + ":pre-;", a + ":ok;" + "y" * 63 + "\n", a + ":ok;" + "z" * 128, a + ":missing",
        a[:-1] + "b:wrong;end")] + [None])
    for w in widths:
        for rewrite in (r"\1", r"\0"):
            ask(file, "prefixes", rf"^{'a' * w}(?:bb)?:(?:pre-)?([^;]+);.*$", rewrite, 1)
    table(file, "waves", ["".join(file.random.choices(alphabet, k=n)) for n in [0, 1, 2, 3, 5, 9, 40, 4, 200, 0, 17, 300, 6] * 8])
    for name, pattern in itertools.product(("short", "long", "waves"), CAPTURES + WHOLE):
        groups = groups_of(pattern)
        rewrites = ["-", "", r"\0", r"[\0\0]"] + ([r"\1", r"<\1\1>", "<" + ":".join(rf"\{g}" for g in range(1, groups + 1)) + ">", r"\\\1$1"] if groups else [])
        for rewrite in file.random.sample(rewrites, 2):
            ask(file, name, pattern, rewrite, file.random.randint(0, groups + (groups < 9 and file.random.random() < 0.1)))


def many_texts(file):
    """So many that a table of states pays."""
    for name, others in (("letters", ["a", "b", "\n"]), ("words", ["a", "b", " ", "é", "7"])):
        table(file, name, [None if file.random.random() < 0.02 else "".join(file.random.choices(LETTERS if i % 3 else others, k=file.random.choice([0, 1, 2, 3, 5, 8, 20, 60]))) for i in range(1500)])
    patterns = STATES + [file.random.choice(["", "", "(?i)", "(?m)", "(?s)"]) + pattern_of(file.random) for _ in range(90)]
    for pattern in patterns:
        ask(file, "letters", pattern)
    for _ in range(45):
        parts = [f"({part})" if "|" in part else part for part in (pattern_of(file.random, 1) for _ in range(file.random.randint(1, 3)))]
        patterns.append(file.random.choice(["", "(?i)", "(?m)", "(?s)"]) + r"\b".join([*parts, ""] if file.random.random() < 0.5 else ["", *parts]))
    for pattern in WORDS + patterns[-45:]:
        ask(file, "words", pattern, r"<\0>")


def patterns(file):
    """Random patterns, replacements and groups. Some patterns are wrong."""
    for number in range(8):
        name = f"t{number}"
        table(file, name, ["", "a", "\n", None] + ["".join(file.random.choices(LETTERS, k=file.random.choice([1, 2, 3, 5, 8, 20, 60]))) for _ in range(20)])
        for _ in range(60):
            pattern = file.random.choice(["", "", "", "(?i)", "(?m)", "(?s)"]) + pattern_of(file.random)
            groups = groups_of(pattern)
            rewrite = "".join(file.random.choices(["-", "", r"\0", "<", "é", r"\\", *(rf"\{g}" for g in range(1, min(groups, 9) + 1))], k=file.random.randint(0, 3)))
            ask(file, name, pattern, rewrite, file.random.randint(0, min(groups, 9)))
    # In a key, a window, a join and a condition.
    for name in ("t1", "t2"):
        for pattern in ("^[a-c]", r"[0-9]+|\s", "(?i)[ks]"):
            file.query(f"SELECT regexp_extract(s, '{pattern}') AS k, count(*) AS n, min(i) AS first FROM {name} GROUP BY 1 ORDER BY first")
            file.query(f"SELECT i, lag(regexp_replace(s, '{pattern}', '!', 'g')) OVER (ORDER BY i) AS before FROM {name} ORDER BY i")
            file.query(f"SELECT a.i, b.i AS j FROM {name} AS a JOIN t3 AS b ON a.i = b.i AND regexp_matches(a.s || b.s, '{pattern}') ORDER BY a.i")
            file.query(f"SELECT i, CASE WHEN regexp_matches(s, '{pattern}') OR s IS NULL THEN regexp_extract(s, '{pattern}') ELSE s END AS x FROM {name} "
                       f"WHERE coalesce(NOT regexp_matches(s, 'x'), true) ORDER BY i")
    for message, wrong in REFUSED.items():
        file.refused("Invalid", message, *wrong, form="SELECT regexp_matches(s, '{}') FROM t0")
    for message, wrong in {"trailing backslash": ["\\"], "follow a backslash with a digit": [r"\x"], "refers to a group that does not exist": [r"\2"]}.items():
        file.refused("Invalid", message, *wrong, form="SELECT regexp_replace(s, '(a)', '{}') FROM t0")
    file.refused("Invalid", "group", "-1", "10", form="SELECT regexp_extract(s, '(a)', {}) FROM t0")


FILES = {"captures": captures, "many_texts": many_texts, "patterns": patterns}
