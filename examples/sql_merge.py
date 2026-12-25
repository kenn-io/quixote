"""Bring a table up to date with MERGE: change known rows, add new ones, drop the rest."""
import pyarrow as pa
import quixote as qe

incoming = pa.table({
    "id": pa.array([2, 3, 4], type=pa.int32()),
    "amount": pa.array([25, 30, 40], type=pa.int32()),
    "cancelled": [False, True, False],
})

with qe.Session() as session:
    session.execute("""
        CREATE TABLE orders (id INTEGER NOT NULL, amount INTEGER, note VARCHAR);
        INSERT INTO orders VALUES (1, 10, 'paid'), (2, 20, 'open'), (3, 30, 'open');
    """)
    session.register("incoming", incoming)
    session.execute("""
        MERGE INTO orders AS o USING incoming AS i ON o.id = i.id
        WHEN MATCHED AND i.cancelled THEN DELETE
        WHEN MATCHED THEN UPDATE SET amount = i.amount
        WHEN NOT MATCHED AND NOT i.cancelled THEN INSERT (id, amount) VALUES (i.id, i.amount)
    """)
    result = session.sql("SELECT * FROM orders ORDER BY id").to_arrow()

assert result.to_pydict() == {"id": [1, 2, 4], "amount": [10, 25, 40], "note": ["paid", "open", None]}
print(result)
