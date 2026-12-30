"""The examples shown on the front page produce the outputs shown beside them."""
from pathlib import Path
import runpy

import quixote as qe

EXAMPLES = next(
    path for folder in Path(__file__).resolve().parents
    if (path := folder / "examples" / "front_page").is_dir()
)
SANCHO = EXAMPLES.parent / "sancho"


def test_front_page_bars_sql_matches_output_and_sancho():
    mod = runpy.run_path(str(EXAMPLES / "run.py"))
    sql_table, text = mod["run_bars"]()
    assert text + "\n" == (EXAMPLES / "bars.txt").read_text(encoding="utf-8")

    with qe.Session() as session:
        session.execute((SANCHO / "tables.sql").read_text(encoding="utf-8"))
        sancho_table = session.sancho((SANCHO / "bars.sancho").read_text(encoding="utf-8")).to_arrow()
    assert sql_table.to_pylist() == sancho_table.to_pylist()


def test_front_page_parquet_orders_sql_matches_output():
    mod = runpy.run_path(str(EXAMPLES / "run.py"))
    table, text = mod["run_parquet_orders"]()
    assert text + "\n" == (EXAMPLES / "parquet_orders.txt").read_text(encoding="utf-8")
    assert table.to_pydict() == {
        "region": ["north", "east", "west", "south"],
        "orders": [3, 3, 2, 2],
        "revenue": [1460, 810, 600, 330],
        "avg_order": [486.67, 270.0, 300.0, 165.0],
        "pct_revenue": [45.6, 25.3, 18.8, 10.3],
    }


def test_front_page_lookahead_loop_matches_outputs_and_repaired_sql():
    mod = runpy.run_path(str(EXAMPLES / "run.py"))
    broken_source = (EXAMPLES / "lookahead_broken.sancho").read_text(encoding="utf-8")
    fixed_source = (EXAMPLES / "lookahead_fixed.sancho").read_text(encoding="utf-8")
    assert broken_source.replace("through ts", "known by ts") == fixed_source

    sql_table, sql_text = mod["run_lookahead_sql"]()
    assert sql_text + "\n" == (EXAMPLES / "lookahead_sql.txt").read_text(encoding="utf-8")
    # Trade at 14:31:00 (180.25) silently reads the 14:34:20 high (182.45).
    assert sql_table["high"].to_pylist() == [182.45, 182.45, 182.45, 183.15, 183.15]

    _, refused_text = mod["run_lookahead_broken"]()
    assert refused_text + "\n" == (EXAMPLES / "lookahead_broken.txt").read_text(encoding="utf-8")

    fixed_table, fixed_text = mod["run_lookahead_fixed"]()
    assert fixed_text + "\n" == (EXAMPLES / "lookahead_fixed.txt").read_text(encoding="utf-8")
    assert fixed_table["high"].to_pylist() == [None, None, None, 182.45, 182.45]

    # The corrected SQL (checking the end of the 5-minute bar) gives the same result.
    repaired_sql = (EXAMPLES / "lookahead.sql").read_text(encoding="utf-8").replace(
        "b.start <= t.ts", "b.start + INTERVAL 5 MINUTE <= t.ts"
    )
    repaired_table, _ = mod["run_lookahead_sql"](repaired_sql)
    assert repaired_table.to_pylist() == fixed_table.to_pylist()
