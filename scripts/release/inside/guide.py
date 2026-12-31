"""Run every Python block of the README and the guide as a user would: saved to a file in an empty folder, with the Python of this environment.

guide.py SOURCE [NAME...]   prints one line for each block, and the end of the error if one fails. With names, only the blocks
whose page or example has one of them in its name.
"""
from __future__ import annotations

from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap

NEWS = """import datetime as dt
from datetime import timedelta
import pyarrow as pa, quixote as qe
t = dt.datetime(2026, 1, 1)
news = qe.from_arrow(pa.table({"ts": [t], "sym": ["A"]}))
trades = qe.from_arrow(pa.table({"ts": [t], "sym": ["A"], "size": [5]}))
"""
ORDERS_OPEN = """import datetime as dt
import pyarrow as pa, quixote as qe
t = dt.datetime(2026, 1, 1)
orders = qe.from_arrow(pa.table({"sym": ["A"], "opened": [t], "closed": [t]}))
trades = qe.from_arrow(pa.table({"ts": [t], "sym": ["A"], "size": [5]}))
"""
QUOTES = """import datetime as dt
from datetime import timedelta
import pyarrow as pa, quixote as qe
t = dt.datetime(2026, 1, 1)
trades = qe.from_arrow(pa.table({"ts": [t], "sym": ["A"]}))
quotes = qe.from_arrow(pa.table({"ts": [t], "sym": ["A"], "bid": [1.0]}))
"""
SANCHO_FILES = """from pathlib import Path
import pyarrow as pa, quixote as qe
Path("examples/sancho/library").mkdir(parents=True)
Path("examples/sancho/library/double.sancho").write_text("function double(v) = v * 2")
program = 'use double from "library/double.sancho"\\n\\ninput t\\n  x : int\\n\\ntable r: each row of t\\n  y = double(x)'
session = qe.Session()
session.register("t", pa.table({"x": [1]}))
"""
VECTORS = """import pyarrow as pa, quixote as qe
result = pa.table(qe.from_arrow(pa.table({"v": pa.array([[0.5] * 768], pa.list_(pa.float32(), 768))})).collect())
"""
TRADES = """import datetime, pyarrow as pa, quixote as qe
session = qe.Session()
moment = pa.array([datetime.datetime(2026, 1, 5, 9, 30)], pa.timestamp("us"))
session.register("trades", pa.table({"sym": ["A"], "Trade Price": [1.0], "local": moment}))
"""
ORDERS = """import quixote as qe
qe.execute("CREATE TABLE orders (region VARCHAR, amount BIGINT)")
"""
# Some blocks of a line or two go on from the text before them. The text that finds such a block, and what a reader has at that point.
BEFORE = {
    "quixote.memory_limit": "import quixote.adbc\n",
    "quixote.query_memory_limit": "import quixote.adbc\n",
    "default_runtime().memory_limit // 16": "import quixote as qe\n",
    "kept_memory_limit=0": "import quixote as qe\n",
    "news.window_join(": NEWS,
    "orders.window_join(": ORDERS_OPEN,
    "valid_at_start=True)": QUOTES,
    "session.sancho(program, files=files)": SANCHO_FILES,
    'vectors = result["v"].cast(': VECTORS,
    "CREATE VIEW fills AS": TRADES,
    'params=("east", 50)': ORDERS,
}
LEFT_OUT = {
    "examples/adbc_dbc.py": "needs `dbc install`",
    "examples/tpch/q6.py": "needs a data file",
    "examples/vortex_roundtrip.py": "needs a build with Vortex",
}


def blocks(root: Path, page: Path):
    """The Python blocks of a page: the line, the example that a block includes, and the program."""
    text = page.read_text(encoding="utf-8")
    for block in re.finditer(r"^( *)```python[^\n]*\n(.*?)^\1```", text, re.DOTALL | re.MULTILINE):
        program = textwrap.dedent(block[2])
        example = re.search(r'--8<-- "([^"]+)"', program)
        program = re.sub(r'^--8<-- "([^"]+)"$', lambda include: (root / include[1]).read_text(encoding="utf-8"), program, flags=re.MULTILINE)
        if not example:
            program = "".join(before for key, before in BEFORE.items() if key in program) + program
        yield text[: block.start()].count("\n") + 1, example[1] if example else "in the page", program


def run(program: str) -> str | None:
    """The end of its error, or None if it ends well. The last line alone can be the mark below a line of SQL."""
    with tempfile.TemporaryDirectory() as folder:
        Path(folder, "program.py").write_text(program, encoding="utf-8")
        try:
            result = subprocess.run([sys.executable, "program.py"], cwd=folder, capture_output=True, text=True, timeout=60)
        except subprocess.TimeoutExpired:
            return "does not end within 60 s"
        if result.returncode == 0:
            return None
        return "\n     ".join(result.stderr.strip().splitlines()[-4:]) or f"exit {result.returncode}"


def main(root: Path, only: list[str]) -> int:
    count = failed = 0
    for page in [root / "README.md", *sorted((root / "docs/user").rglob("*.md"))]:
        for line, example, program in blocks(root, page):
            name = f"{page.name}:{line} {example}"
            if only and not any(part in name for part in only):
                continue
            reason = LEFT_OUT.get(example) or ("it waits for ever, to show that" if "waits for ever" in program else None)
            if reason:
                print("skip", name, "-", reason)
                continue
            error = run(program)
            count += 1
            failed += error is not None
            print("ok  " if error is None else "FAIL", name, *([] if error is None else ["-", error]), flush=True)
    print(count, "blocks,", failed, "failed")
    return int(failed > 0 or count == 0)


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]).resolve(), sys.argv[2:]))
