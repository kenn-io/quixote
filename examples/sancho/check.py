"""Look for a mistake in a program before there are any data, as an editor or an agent does."""
import pyarrow as pa
import quixote as qe

PROGRAM = """
input trades
  series sym : text
  time   ts : instant
  price : float

table result: each row of trades
  keep price
  change = price - next(price)
"""
trades = pa.schema([("sym", pa.string()), ("ts", pa.timestamp("us", "UTC")), ("price", pa.float64())])

with qe.Session() as session:
    session.register("trades", trades.empty_table())
    mistakes = session.check_sancho(PROGRAM)
    repaired = session.check_sancho(PROGRAM.replace("next(price)", "prior(price)"))

for mistake in mistakes:
    print(f"{mistake['kind']}, line {mistake['line']}, columns {mistake['column']} to {mistake['end_column']}")
    print(mistake["message"])
    print(mistake["hint"])
assert repaired == []
