"""Polars DataFrame integration, nested Arrow normalization, and SQL caller-scope lookup."""

from __future__ import annotations

import os
import pytest
import pyarrow as pa
import polars as pl
import quixote as qe


GLOBAL_POLARS_DF = pl.DataFrame({"k": ["g1", "g2"], "v": [100, 200]})


def test_from_polars_dataframe_and_series():
    df = pl.DataFrame(
        {
            "region": ["east", "west", "east", "west"],
            "label": ["a", "a string longer than twelve bytes", "b", "another long string value"],
            "amount": [10, 20, 30, 5],
        }
    )
    out = (
        qe.from_polars(df)
        .filter(qe.col("amount") >= 10)
        .group_by("region")
        .agg(qe.col("amount").sum().alias("total"))
        .sort("region")
        .to_polars()
    )
    assert out.to_dict(as_series=False) == {"region": ["east", "west"], "total": [40, 20]}

    for series in (pl.Series("word", ["short", "longer than twelve bytes"]), pl.Series("pair", [{"a": 1}, {"a": 2}]), pl.Series("n", [1, 2])):
        query = qe.from_polars(series)
        want = query.to_polars()
        assert want.height == 2 and query.to_polars().equals(want)
        # Also if nobody reads the column.
        counted = qe.sql("SELECT count(*) AS n FROM words", tables={"words": series})
        assert [counted.to_polars()["n"].to_list() for _ in range(2)] == [[2], [2]]
        both = qe.sql("SELECT count(*) AS n FROM words a, words b", tables={"words": series})
        assert both.to_polars()["n"].to_list() == [4]
    assert qe.from_polars(pl.Series("word", ["short", "longer than twelve bytes"])).to_polars().to_dict(as_series=False) == {
        "word": ["short", "longer than twelve bytes"],
    }


def test_polars_nested_string_binary_and_categorical_columns():
    df = pl.DataFrame(
        {
            "id": [1, 2, 3],
            "tags": [["a", "a string exceeding twelve bytes"], None, [None, "z"]],
            "blobs": [[b"x", b"binary exceeding twelve bytes"], [], [b"y"]],
            "info": [
                {"code": 10, "name": "short"},
                None,
                {"code": 30, "name": "a struct string exceeding twelve bytes"},
            ],
            "nested": [
                [{"k": "k1", "vals": ["v1", "a deeply nested long string value"]}],
                [],
                [{"k": "k2", "vals": [None]}],
            ],
            "cats": pl.Series([["east", "west"], ["east"], None], dtype=pl.List(pl.Categorical)),
            "cat_struct": pl.Series(
                [{"r": "east", "n": 1}, {"r": "west", "n": 2}, {"r": None, "n": 3}],
                dtype=pl.Struct({"r": pl.Categorical, "n": pl.Int64}),
            ),
        }
    )

    roundtrip = qe.from_polars(df).to_polars()
    assert roundtrip["id"].to_list() == [1, 2, 3]
    assert roundtrip["tags"].to_list() == [["a", "a string exceeding twelve bytes"], None, [None, "z"]]
    assert roundtrip["blobs"].to_list() == [[b"x", b"binary exceeding twelve bytes"], [], [b"y"]]
    assert roundtrip["info"].to_list() == [
        {"code": 10, "name": "short"},
        None,
        {"code": 30, "name": "a struct string exceeding twelve bytes"},
    ]
    assert roundtrip["nested"].to_list() == [
        [{"k": "k1", "vals": ["v1", "a deeply nested long string value"]}],
        [],
        [{"k": "k2", "vals": [None]}],
    ]
    assert roundtrip["cats"].to_list() == [["east", "west"], ["east"], None]
    assert roundtrip["cat_struct"].to_list() == [
        {"r": "east", "n": 1},
        {"r": "west", "n": 2},
        {"r": None, "n": 3},
    ]

    # Verify nested expressions evaluate on normalized Polars columns.
    projected = (
        qe.from_polars(df)
        .select(
            qe.col("id"),
            qe.col("tags").list_length().alias("n_tags"),
            qe.col("info").struct_field("name").alias("info_name"),
            qe.col("cat_struct").struct_field("r").alias("cat_r"),
        )
        .to_polars()
    )
    assert projected.to_dict(as_series=False) == {
        "id": [1, 2, 3],
        "n_tags": [2, None, 2],
        "info_name": ["short", None, "a struct string exceeding twelve bytes"],
        "cat_r": ["east", "west", None],
    }

    # Verify sliced DataFrames preserve child offsets and lengths.
    sliced = df.slice(1, 2)
    sliced_out = qe.from_polars(sliced).select("id", "tags", "info").to_polars()
    assert sliced_out["id"].to_list() == [2, 3]
    assert sliced_out["tags"].to_list() == [None, [None, "z"]]
    assert sliced_out["info"].to_list() == [
        None,
        {"code": 30, "name": "a struct string exceeding twelve bytes"},
    ]


def test_sql_resolves_local_and_global_dataframes():
    orders = pl.DataFrame(
        {
            "id": [1, 2, 3],
            "region": ["east", "west", "east"],
            "amount": [10, 25, 15],
        }
    )
    pa_extra = pa.table({"region": ["east", "west"], "multiplier": [2, 3]})
    qe_result = qe.from_polars(pl.DataFrame({"region": ["east"], "bonus": [5]})).collect()

    # Default qe.sql()/qe.execute() do not read unregistered caller variables.
    with pytest.raises(ValueError, match="unknown table"):
        qe.sql("SELECT * FROM orders")
    with pytest.raises(ValueError, match="unknown table"):
        qe.execute("SELECT * FROM orders")
    with pytest.raises(ValueError, match="unknown table"):
        qe.sql("SELECT * FROM GLOBAL_POLARS_DF")
    with pytest.raises(ValueError, match="unknown table"):
        qe.execute("SELECT * FROM GLOBAL_POLARS_DF")

    out = qe.sql(
        "SELECT o.region, sum(o.amount) * e.multiplier + coalesce(b.bonus, 0) AS score "
        "FROM orders o "
        "JOIN pa_extra e ON o.region = e.region "
        "LEFT JOIN qe_result b ON o.region = b.region "
        "GROUP BY o.region, e.multiplier, b.bonus "
        "ORDER BY o.region",
        python_tables=True,
    ).to_polars()
    assert out.to_dict(as_series=False) == {"region": ["east", "west"], "score": [55, 75]}

    # Module-level global variable is resolved with opt-in when not shadowed by a local.
    global_out = qe.sql("SELECT sum(v) AS total FROM GLOBAL_POLARS_DF", python_tables=True).to_polars()
    assert global_out.to_dict(as_series=False) == {"total": [300]}

    exec_out = qe.execute("SELECT sum(v) AS total FROM GLOBAL_POLARS_DF", python_tables=True).table
    assert exec_out is not None
    assert exec_out.to_polars().to_dict(as_series=False) == {"total": [300]}

    # Local variable shadows a global of the same name.
    def run_shadowed():
        GLOBAL_POLARS_DF = pl.DataFrame({"v": [7, 8]})  # noqa: N806
        return qe.sql("SELECT sum(v) AS total FROM GLOBAL_POLARS_DF", python_tables=True).to_polars()

    assert run_shadowed().to_dict(as_series=False) == {"total": [15]}


def test_session_sql_and_execute_require_opt_in_for_python_tables(tmp_path):
    chunked = pl.concat(
        [
            pl.DataFrame({"id": [1, 2], "name": ["alpha", "beta long string value"]}),
            pl.DataFrame({"id": [3, 4], "name": ["gamma", "delta long string value"]}),
        ],
        rechunk=False,
    )
    reader = pa.RecordBatchReader.from_batches(
        pa.schema([("id", pa.int64())]),
        [pa.record_batch({"id": [2, 3]}), pa.record_batch({"id": [4]})],
    )
    pub = pl.DataFrame({"id": [10]})

    with qe.Session() as session:
        # Explicit Session never resolves caller locals/globals by default, with or without tables=.
        with pytest.raises(ValueError, match="unknown table"):
            session.sql("SELECT * FROM chunked")
        with pytest.raises(ValueError, match="unknown table"):
            session.execute("SELECT * FROM chunked")
        with pytest.raises(ValueError, match="unknown table"):
            session.sql("SELECT * FROM chunked", tables={"pub": pub})
        with pytest.raises(ValueError, match="unknown table"):
            session.execute("SELECT * FROM chunked", tables={"pub": pub})

        # Top-level qe.sql()/qe.execute() also require explicit opt-in and disable fallback when tables= is passed.
        with pytest.raises(ValueError, match="unknown table"):
            qe.sql("SELECT * FROM chunked")
        with pytest.raises(ValueError, match="unknown table"):
            qe.execute("SELECT * FROM chunked")
        with pytest.raises(ValueError, match="unknown table"):
            qe.sql("SELECT * FROM chunked", tables={"pub": pub})
        with pytest.raises(ValueError, match="unknown table"):
            qe.sql("SELECT * FROM chunked", tables={})
        with pytest.raises(ValueError, match="unknown table"):
            qe.execute("SELECT * FROM chunked", tables={"pub": pub})
        with pytest.raises(ValueError, match="unknown table"):
            qe.sql("SELECT * FROM chunked", python_tables=False)
        with pytest.raises(ValueError, match="unknown table"):
            qe.execute("SELECT * FROM chunked", python_tables=False)

        # Combining python_tables=True with explicit tables= is rejected.
        with pytest.raises(ValueError, match="cannot be combined"):
            session.sql("SELECT * FROM pub", tables={"pub": pub}, python_tables=True)
        with pytest.raises(ValueError, match="cannot be combined"):
            session.execute("SELECT * FROM pub", tables={"pub": pub}, python_tables=True)
        with pytest.raises(ValueError, match="cannot be combined"):
            qe.sql("SELECT * FROM pub", tables={"pub": pub}, python_tables=True)
        with pytest.raises(ValueError, match="cannot be combined"):
            qe.execute("SELECT * FROM pub", tables={"pub": pub}, python_tables=True)

        # Opt-in python_tables=True on explicit Session resolves self-joins, DESCRIBE, EXPLAIN, and DML.
        joined = session.sql(
            "SELECT a.id, b.name FROM chunked a JOIN chunked b ON a.id = b.id "
            "JOIN reader r ON a.id = r.id ORDER BY a.id",
            python_tables=True,
        ).to_polars()
        assert joined.to_dict(as_series=False) == {
            "id": [2, 3, 4],
            "name": ["beta long string value", "gamma", "delta long string value"],
        }

        described = session.sql("DESCRIBE chunked", python_tables=True).to_polars()
        assert described["column_name"].to_list() == ["id", "name"]
        explained = session.sql("EXPLAIN SELECT id FROM chunked", python_tables=True).to_polars()
        assert len(explained) == 1

        res = session.execute(
            "CREATE TABLE t1 AS SELECT * FROM chunked WHERE id <= 2;"
            "INSERT INTO t1 SELECT * FROM chunked WHERE id > 2;"
            "SELECT count(*) AS n FROM t1",
            python_tables=True,
        ).table
        assert res is not None
        assert res.to_polars().to_dict(as_series=False) == {"n": [4]}

        if os.environ.get("QUIXOTE_TEST_PARQUET"):
            out_file = tmp_path / "from_polars.parquet"
            session.execute(
                f"COPY (SELECT id, name FROM chunked ORDER BY id) TO '{out_file}' (FORMAT PARQUET)",
                python_tables=True,
            )
            assert qe.scan_parquet(out_file).to_polars().to_dict(as_series=False) == {
                "id": [1, 2, 3, 4],
                "name": ["alpha", "beta long string value", "gamma", "delta long string value"],
            }


def test_sql_precedence_over_caller_locals():
    df = pl.DataFrame({"x": [1]})
    explicit = pl.DataFrame({"x": [2]})
    registered = pl.DataFrame({"x": [3]})

    with qe.Session() as session:
        # Local resolves when opted in and nothing else defines `df`.
        assert session.sql("SELECT x FROM df", python_tables=True).to_polars()["x"].to_list() == [1]

        # CTE wins over local.
        assert (
            session.sql("WITH df AS (SELECT 99 AS x) SELECT x FROM df", python_tables=True).to_polars()["x"].to_list()
            == [99]
        )

        # Explicit tables= wins over local (and disables fallback).
        assert session.sql("SELECT x FROM df", tables={"df": explicit}).to_polars()["x"].to_list() == [2]

        # Registered catalog table wins over local.
        session.register("df", registered)
        assert session.sql("SELECT x FROM df", python_tables=True).to_polars()["x"].to_list() == [3]

        # Explicit tables= still wins over registered catalog table.
        assert session.sql("SELECT x FROM df", tables={"df": explicit}).to_polars()["x"].to_list() == [2]


def test_sql_caller_scope_safety_and_negative_cases():
    df = pl.DataFrame({"x": [1, 2]})
    myDf = pl.DataFrame({"x": [42]})  # noqa: N806
    not_a_table = 123
    a_string = "not_a_parquet_file.parquet"
    DataFrame = pl.DataFrame  # noqa: N806

    with qe.Session() as session:
        # Views must not capture transient caller variables even with python_tables=True.
        with pytest.raises(ValueError, match="unknown table"):
            session.execute("CREATE VIEW v AS SELECT * FROM df", python_tables=True)
        with pytest.raises(ValueError, match="unknown table"):
            session.execute("CREATE TEMP VIEW v AS SELECT * FROM df", python_tables=True)

        # Qualified names do not fall back to caller Python variables.
        with pytest.raises(ValueError, match="unknown table"):
            session.sql("SELECT * FROM main.df", python_tables=True)

        # Non-table locals and class objects are ignored rather than misread.
        for name in ("not_a_table", "a_string", "DataFrame"):
            with pytest.raises(ValueError, match="unknown table"):
                session.sql(f"SELECT * FROM {name}", python_tables=True)

        # Exact case matches; mismatched case does not.
        assert session.sql("SELECT x FROM myDf", python_tables=True).to_polars()["x"].to_list() == [42]
        with pytest.raises(ValueError, match="unknown table"):
            session.sql("SELECT x FROM MYDF", python_tables=True)

    # A Query bound to another Session fails cleanly instead of mixing sessions.
    with qe.Session() as s1, qe.Session() as s2:
        other_query = s1.from_polars(df)
        with pytest.raises(ValueError, match="does not belong to this session"):
            s2.sql("SELECT * FROM other_query", python_tables=True)


def test_polars_lazyframe_gives_actionable_error():
    lf = pl.DataFrame({"x": [1, 2]}).lazy()

    with pytest.raises(TypeError, match=r"LazyFrame.*\.collect\(\)"):
        qe.from_polars(lf)
    with pytest.raises(TypeError, match=r"LazyFrame.*\.collect\(\)"):
        qe.from_arrow(lf)
    with pytest.raises(TypeError, match=r"LazyFrame.*\.collect\(\)"):
        qe.sql("SELECT * FROM t", tables={"t": lf})
    with pytest.raises(ValueError, match="unknown table"):
        qe.sql("SELECT * FROM lf")
    with pytest.raises(TypeError, match=r"LazyFrame.*\.collect\(\)"):
        qe.sql("SELECT * FROM lf", python_tables=True)
    with qe.Session() as session:
        with pytest.raises(TypeError, match=r"LazyFrame.*\.collect\(\)"):
            session.register("t", lf)


def test_nested_map_with_string_views_and_dictionary_keys_and_closure_and_error_propagation():
    # Arrow map<string_view, list<string_view>> normalizes keys (non-nullable) and nested list items.
    map_type = pa.map_(pa.string_view(), pa.list_(pa.string_view()))
    map_table = pa.table({"m": pa.array([[("k1", ["a", "a long value over twelve bytes"])], [("k2", [None])]], type=map_type)})
    out = qe.sql("SELECT m FROM map_table", python_tables=True).to_arrow()
    assert out.schema.field("m").type == pa.map_(pa.string(), pa.list_(pa.string()))
    assert out.column("m").to_pylist() == [
        [("k1", ["a", "a long value over twelve bytes"])],
        [("k2", [None])],
    ]

    # Arrow map with non-nullable dictionary keys whose dictionary values permit nulls.
    dict_keys = pa.DictionaryArray.from_arrays(
        pa.array([0, 1], type=pa.int32()),
        pa.array(["k1", "k2", None], type=pa.string()),
    )
    dict_map = pa.MapArray.from_arrays([0, 2], dict_keys, pa.array([10, 20], type=pa.int64()))
    dict_map_table = pa.table({"m": dict_map})
    dict_out = qe.from_arrow(dict_map_table).to_arrow()
    assert dict_out.schema.field("m").type == pa.map_(pa.string(), pa.int64())
    assert dict_out.column("m").to_pylist() == [[("k1", 10), ("k2", 20)]]

    bad_dict_keys = pa.DictionaryArray.from_arrays(
        pa.array([0, 2], type=pa.int32()),
        pa.array(["k1", "k2", None], type=pa.string()),
    )
    bad_dict_map = pa.MapArray.from_arrays([0, 2], bad_dict_keys, pa.array([10, 20], type=pa.int64()))
    with pytest.raises(ValueError, match="non-null"):
        qe.from_arrow(pa.table({"m": bad_dict_map})).collect()

    # Closure free variable resolves from caller frame, while uncaptured outer-frame
    # locals are not leaked across function calls.
    outer_df = pl.DataFrame({"v": [11, 22]})

    def inner_captured():
        _ = outer_df
        return qe.sql("SELECT sum(v) AS s FROM outer_df", python_tables=True).to_polars()["s"].to_list()

    def inner_uncaptured():
        return qe.sql("SELECT sum(v) AS s FROM outer_df", python_tables=True).to_polars()["s"].to_list()

    assert inner_captured() == [33]
    with pytest.raises(ValueError, match="unknown table"):
        inner_uncaptured()

    # Exception from a broken Arrow producer in caller locals propagates cleanly.
    class BrokenProducer:
        def __arrow_c_stream__(self, requested_schema=None):
            raise RuntimeError("boom from producer")

    broken = BrokenProducer()
    with pytest.raises(RuntimeError, match="boom from producer"):
        qe.sql("SELECT * FROM broken", python_tables=True)
