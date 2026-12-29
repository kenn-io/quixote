"""The SQL queries shown on the front page produce the outputs shown beside them."""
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
