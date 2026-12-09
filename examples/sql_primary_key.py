"""Declare a table's primary key so GROUP BY compares only that key."""
import pyarrow as pa
import quixote as qe


def run():
    customer = pa.table({
        "id": pa.array([1, 2, 3], type=pa.int64()),
        "name": ["Ada", "Grace", "Edsger"],
        "city": ["London", "New York", "Rotterdam"],
    })
    orders = pa.table({
        "customer_id": pa.array([1, 1, 2, 3, 3, 3], type=pa.int64()),
        "amount": pa.array([120, 75, 30, 200, 15, 60], type=pa.int64()),
    })
    with qe.Runtime(cpu_threads=2, io_threads=1, memory_limit="64 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="16 MiB") as session:
            # No two customers share an id. Quixote trusts this and does not check it.
            session.register("customer", customer, primary_key=["id"])
            session.register("orders", orders)
            query = session.sql("""
                SELECT id, name, city, sum(amount) AS total
                FROM customer JOIN orders ON id = customer_id
                GROUP BY id, name, city
                ORDER BY id
            """)
            # The plan groups the orders by their customer alone, then looks each customer up once.
            plan = query.explain()
            result = query.collect()
    return pa.table(result), plan


if __name__ == "__main__":
    result, plan = run()
    assert result.to_pydict() == {
        "id": [1, 2, 3], "name": ["Ada", "Grace", "Edsger"],
        "city": ["London", "New York", "Rotterdam"], "total": [195, 30, 275],
    }
    # A group's keys come before the semicolon and its values after: one key, one total.
    group = next(stage for stage in plan.split(" -> ") if stage.startswith("group ["))
    assert ";" in group and "," not in group
    print(result)
