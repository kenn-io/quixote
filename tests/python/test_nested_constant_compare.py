import math
import pyarrow as pa
import pytest
import quixote as qe


def test_nested_constant_comparisons_match_column_comparisons():
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        tbl = pa.table(
            {
                "id": pa.array([1, 2, 3, 4, 5, 6], type=pa.int64()),
                "l": pa.array([[7], [8], [], [7, None], None, [None]], type=pa.list_(pa.int64())),
                "ll": pa.array([[7], [8], [], [7, None], None, [None]], type=pa.large_list(pa.int64())),
                "s": pa.array(
                    [
                        {"a": 7, "b": "x"},
                        {"a": 8, "b": "y"},
                        {"a": 7, "b": None},
                        {"a": None, "b": "x"},
                        None,
                        {"a": None, "b": None},
                    ],
                    type=pa.struct([("a", pa.int64()), ("b", pa.string())]),
                ),
                "f": pa.array(
                    [[0.0, 1.0], [-0.0, 1.0], [float("nan"), 1.0], [float("inf"), 1.0], None, []],
                    type=pa.list_(pa.float64()),
                ),
                "k": pa.array(
                    [["key 7"], ["key 8"], [""], [], None, ["key 7", None]],
                    type=pa.list_(pa.string()),
                ),
                "mp": pa.array(
                    [[("a", 1)], [("a", None)], [], [("a", 1), ("b", 2)], None, [("b", 2)]],
                    type=pa.map_(pa.string(), pa.int64()),
                ),
            }
        )
        session.register("t", tbl)

        checks = [
            ("l", "[7]"),
            ("l", "CAST([] AS BIGINT[])"),
            ("l", "[7, NULL]"),
            ("l", "CAST(NULL AS BIGINT[])"),
            ("ll", "CAST([7] AS BIGINT[])"),
            ("s", "{'a': 7, 'b': 'x'}"),
            ("s", "{'a': 7, 'b': CAST(NULL AS VARCHAR)}"),
            ("s", "CAST(NULL AS STRUCT(a BIGINT, b VARCHAR))"),
            ("f", "[0.0, 1.0]"),
            ("f", "[-0.0, 1.0]"),
            ("f", "[CAST('NaN' AS DOUBLE), 1.0]"),
            ("k", "['key 7']"),
            ("k", "['key 7', CAST(NULL AS VARCHAR)]"),
            ("k", "CAST([] AS VARCHAR[])"),
            ("mp", "MAP(['a'], [1])"),
            ("mp", "MAP(['a'], [CAST(NULL AS BIGINT)])"),
            ("mp", "MAP(CAST([] AS VARCHAR[]), CAST([] AS BIGINT[]))"),
        ]
        ops = ["=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"]
        for col, lit in checks:
            for op in ops:
                got = pa.table(session.sql(f"SELECT {col} {op} {lit} AS r FROM t ORDER BY id").collect())["r"].to_pylist()
                ref = pa.table(
                    session.sql(f"SELECT {col} {op} c AS r FROM (SELECT id, {col}, {lit} AS c FROM t) AS q ORDER BY id").collect()
                )["r"].to_pylist()
                assert got == ref, f"{col} {op} {lit}: got={got} ref={ref}"

                got_rev = pa.table(session.sql(f"SELECT {lit} {op} {col} AS r FROM t ORDER BY id").collect())["r"].to_pylist()
                ref_rev = pa.table(
                    session.sql(f"SELECT c {op} {col} AS r FROM (SELECT id, {col}, {lit} AS c FROM t) AS q ORDER BY id").collect()
                )["r"].to_pylist()
                assert got_rev == ref_rev, f"{lit} {op} {col}: got={got_rev} ref={ref_rev}"


def test_nested_constant_in_case_and_error_masking():
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.execute(
            "CREATE TABLE t AS "
            "SELECT id, l, f FROM ("
            "  SELECT 1 AS id, [7] AS l, [-0.0] AS f "
            "  UNION ALL SELECT 2, [8], [CAST('NaN' AS DOUBLE)] "
            "  UNION ALL SELECT 3, [7, NULL], [1.0] "
            "  UNION ALL SELECT 4, CAST([] AS BIGINT[]), CAST([] AS DOUBLE[]) "
            "  UNION ALL SELECT 5, CAST(NULL AS BIGINT[]), CAST(NULL AS DOUBLE[]) "
            ") AS src"
        )

        out = pa.table(
            session.sql(
                "SELECT "
                "  l IN ([7], [8]) AS in_basic, "
                "  l IN ([7], CAST(NULL AS BIGINT[])) AS in_with_null, "
                "  l NOT IN ([7], [8]) AS not_in_basic, "
                "  f IN ([0.0], [CAST('NaN' AS DOUBLE)]) AS in_float, "
                "  CASE WHEN l = [7] THEN 'seven' WHEN l = [7, NULL] THEN 'seven_null' ELSE 'other' END AS searched, "
                "  CASE l WHEN [7] THEN 'seven' WHEN [8] THEN 'eight' WHEN CAST([] AS BIGINT[]) THEN 'empty' ELSE 'other' END AS simple "
                "FROM t ORDER BY id"
            ).collect()
        )
        assert out["in_basic"].to_pylist() == [True, True, False, False, None]
        assert out["in_with_null"].to_pylist() == [True, None, None, None, None]
        assert out["not_in_basic"].to_pylist() == [False, False, True, True, None]
        assert out["in_float"].to_pylist() == [True, True, False, False, None]
        assert out["searched"].to_pylist() == ["seven", "other", "seven_null", "other", "other"]
        assert out["simple"].to_pylist() == ["seven", "eight", "other", "empty", "other"]

        # Error in constant is still masked by NULL column rows and raised on non-NULL rows.
        masked = pa.table(session.sql("SELECT l = [CAST('bad' AS BIGINT)] AS r FROM t WHERE id = 5").collect())
        assert masked["r"].to_pylist() == [None]
        with pytest.raises(ValueError):
            session.sql("SELECT l = [CAST('bad' AS BIGINT)] AS r FROM t WHERE id = 1").collect()


def test_nested_constant_float32_nan_and_neg_zero():
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        tbl = pa.table(
            {
                "id": pa.array([1, 2, 3, 4], type=pa.int64()),
                "v": pa.array([[0.0], [-0.0], [float("nan")], [1.0]], type=pa.list_(pa.float32())),
            }
        )
        session.register("f32", tbl)
        out = pa.table(
            session.sql(
                "SELECT "
                "  v = CAST([0.0] AS FLOAT[]) AS eq_zero, "
                "  v = CAST([-0.0] AS FLOAT[]) AS eq_neg_zero, "
                "  v = CAST([CAST('NaN' AS FLOAT)] AS FLOAT[]) AS eq_nan, "
                "  v < CAST([CAST('NaN' AS FLOAT)] AS FLOAT[]) AS lt_nan "
                "FROM f32 ORDER BY id"
            ).collect()
        )
        assert out["eq_zero"].to_pylist() == [True, True, False, False]
        assert out["eq_neg_zero"].to_pylist() == [True, True, False, False]
        assert out["eq_nan"].to_pylist() == [False, False, True, False]
        assert out["lt_nan"].to_pylist() == [True, True, False, True]
