"""List everyone below a manager, and every page that a link leads to."""
import pyarrow as pa
import quixote as qe

staff = pa.table({
    "id": [1, 2, 3, 4, 5],
    "name": ["Ada", "Ben", "Cleo", "Dan", "Eve"],
    "manager": [None, 1, 1, 2, 4],
})

query = """
    WITH RECURSIVE below AS (
        SELECT id, name, 0 AS level FROM staff WHERE name = 'Ben'
        UNION ALL
        SELECT s.id, s.name, b.level + 1 FROM staff s JOIN below b ON s.manager = b.id
    )
    SELECT name, level FROM below ORDER BY level
"""
result = qe.sql(query, tables={"staff": staff}).to_arrow()

assert result.to_pydict() == {"name": ["Ben", "Dan", "Eve"], "level": [0, 1, 2]}
print(result)

# The links go round in a circle. UNION ends there, because it drops a page that it has seen.
links = pa.table({"source": ["home", "docs", "api", "blog"], "target": ["docs", "api", "home", "home"]})

query = """
    WITH RECURSIVE reached(page) AS (
        SELECT 'home'
        UNION
        SELECT target FROM links JOIN reached ON source = page
    )
    SELECT page FROM reached ORDER BY page
"""
result = qe.sql(query, tables={"links": links}).to_arrow()

assert result["page"].to_pylist() == ["api", "docs", "home"]
print(result)
