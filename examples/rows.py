"""Read the rows of a query as Python values. This needs no other package."""
import quixote as qe

orders = qe.sql("""
    SELECT * FROM (VALUES
        (1, 'tea', 4.50, DATE '2026-12-30'),
        (2, 'coffee', NULL, DATE '2026-12-31')
    ) AS orders(id, item, price, day)
    ORDER BY id
""")

rows = orders.collect().rows()
for id, item, price, day in rows:
    print(id, item, price, day)

# One batch after the other, for a result that is too large to keep.
with orders.stream() as stream:
    for row in stream.rows():
        print(dict(zip(stream.schema.names, row)))

assert [(id, item) for id, item, price, day in rows] == [(1, "tea"), (2, "coffee")]
