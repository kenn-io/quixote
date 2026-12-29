"""Public query workflow checked by ty; no third-party type stubs required."""
from datetime import UTC, datetime
from pathlib import Path
from typing import assert_type

import quixote as qe


def inspect_query(input: object, output: Path) -> None:
    with qe.Runtime(cpu_threads=2, memory_limit="16 MiB", spill_directory=None, max_spill_bytes=0) as runtime:
        with qe.Session(runtime, query_memory_limit="4 MiB") as session:
            query = session.from_arrow(input).filter((qe.col("x") != 2) & qe.col("x").is_not_null())
            assert_type((True | qe.col("flag")) & ~qe.col("flag"), qe.Expr)
            assert_type(qe.col("x").is_null(), qe.Expr)
            assert_type((-qe.col("f") / 2.5).avg(), qe.Expr)
            assert_type(qe.lit_uint64(2**64 - 1) + qe.col("i").cast(qe.uint64), qe.Expr)
            assert_type(qe.lit_float32(1.5) + qe.col("i").cast(qe.float32), qe.Expr)
            assert_type(qe.col("i").cast(qe.Type.float64).min(), qe.Expr)
            assert_type(qe.col("i").try_cast(qe.Type.int8), qe.Expr)
            assert_type(qe.lit("text").max(), qe.Expr)
            assert_type(qe.lit(datetime.now(UTC)).cast(qe.Type.timestamp("us", tz="UTC")), qe.Expr)
            assert_type(qe.Type.date64().id, qe.TypeId)
            assert_type(qe.col("s").cast(qe.Type.large_utf8()), qe.Expr)
            assert_type(qe.col("b").cast(qe.Type.large_binary()), qe.Expr)
            assert_type(qe.lit(b"").cast(qe.Type.binary()).is_in([b"", None]), qe.Expr)
            label = qe.col("text").substr(1, 2)
            assert_type(label.starts_with("a") | label.ends_with("b"), qe.Expr)
            assert_type(label.like("_%") & label.contains("x"), qe.Expr)
            assert_type(qe.if_else(label.is_in(["a", None]), qe.col("day").year(), 0), qe.Expr)
            assert_type(label.regexp_like(r"\d+"), qe.Expr)
            assert_type(label.regexp_extract(r"(\d+)", 1), qe.Expr)
            assert_type(label.regexp_replace(r"(\d+)", r"<\1>", replace_all=True), qe.Expr)
            angle = qe.col("i").sin().atan2(1.0).degrees()
            assert_type(angle.is_nan() | angle.is_infinite(), qe.Expr)
            assert_type(qe.col("i").bitwise_and(7).shift_left(1).bitwise_not().gcd(qe.col("i")), qe.Expr)
            assert_type(label.trim("x").ltrim(label).rtrim(), qe.Expr)
            assert_type(label.slice(2, -2).substr(-1).substr(label.length(), 1), qe.Expr)
            assert_type(label.hex().md5(), qe.Expr)
            cleaned = label.trim().ltrim().rtrim().lower().upper().concat("!")
            assert_type(cleaned.length() + label.byte_length(), qe.Expr)
            day = qe.col("day").date_add_days(3)
            assert_type(day.date_diff_days(qe.col("day")), qe.Expr)
            assert_type(day.strftime("%Y").strptime("%Y"), qe.Expr)
            assert_type(qe.make_timestamp(2024, qe.col("month"), 1, 2, 3, 4.5), qe.Expr)
            assert_type(day.month() + day.day(), qe.Expr)
            selected = query.select("x", (qe.col("x") - 1).alias("previous"))
            assert_type(selected, qe.Query)
            assert_type(query.join(selected, on="x", how="right"), qe.Query)
            assert_type(query.join(selected, on="x", how="full"), qe.Query)
            assert_type(query.join(selected, on="x", how="semi", filter=qe.col("x") > qe.col("previous")), qe.Query)
            assert_type(selected.window(qe.row_number().alias("n"), qe.col("x").lag(default=0).alias("prev"),
                                        partition_by="x", order_by=[qe.SortKey("previous", descending=True)]), qe.Query)
            assert_type(selected.window(qe.col("x").first_value(ignore_nulls=True).alias("first"), order_by="x",
                                        frame=qe.range_between((-1, "month"), None, exclude="ties")), qe.Query)
            assert_type(selected.intersect(selected), qe.Query)
            assert_type(selected.except_(selected, all=True), qe.Query)
            assert_type(selected.limit(3), qe.Query)
            assert_type(selected.sort("x", descending=True), qe.Query)
            assert_type(selected.sort("x", "previous", descending=[False, True]), qe.Query)
            assert_type(selected.schema.fields, tuple[qe.Field, ...])
            assert_type(selected.schema.metadata, tuple[tuple[bytes, bytes], ...])
            assert_type(selected.schema.fields[0].type.id, qe.TypeId)
            result = selected.collect(max_contexts=1)
            assert_type(result, qe.Result)
            assert_type(result.profile, qe.QueryProfile | None)
            assert_type(selected.sink_parquet(output.with_suffix('.profile.parquet'), profile=True), qe.QueryProfile)
            for batch in result.iter_batches():
                assert_type(batch, qe.Batch)
                assert_type(batch.num_rows, int)
            with selected.stream() as stream:
                for batch in stream:
                    assert_type(batch.schema, qe.Schema)
            selected.sink_parquet(output, compression="zstd")
            assert_type(session.scan_parquet(output, columns=["x"]), qe.Query)
            program = "input t\n  x : int\n\ntable result: each row of t\n  keep x\n"
            assert_type(session.sancho(program, params={"least": 1}, tables={"t": query}), qe.Query)
            for mistake in session.check_sancho(program, tables={"t": query}):
                assert_type(mistake["line"], int)
                assert_type(mistake["hint"], str)
            summary = query.group_by("x").agg(qe.count_rows().alias("rows"))
            summary = summary.filter(qe.col("rows") > 0).select("x", (qe.col("rows") + 1).alias("n"))
            assert_type(summary, qe.Query)
            assert_type(runtime.stats()["held_bytes"], int)
            assert_type(runtime.stats()["peak_working_bytes"], int)
            assert_type(runtime.stats()["peak_reserved_bytes"], int)
            assert_type(runtime.stats()["peak_held_bytes"], int)
            assert_type(runtime.stats()["spilled_bytes"], int)
            assert_type(runtime.stats()["peak_spilled_bytes"], int)
            assert_type(runtime.stats()["total_spilled_bytes"], int)


def nested_schema_and_expr() -> None:
    xs = qe.Type.list_(qe.Field("item", qe.Type.int64))
    record = qe.Type.struct([qe.Field("xs", xs)])
    items: qe.Type = record.fields[0].type.value_type
    field: qe.Field = qe.Type.large_list(items).value_field
    value = qe.struct_(values=qe.col(field.name)).struct_field("values")
    assert_type(value.list_element(-1), qe.Expr)
    assert_type(value.list_length(), qe.Expr)
    assert_type(value.list_contains(2), qe.Expr)
    m = qe.Type.map_(qe.Type.utf8, items, keys_sorted=True)
    assert_type(m.key_field, qe.Field)
    assert_type(m.item_field, qe.Field)
    assert_type(m.keys_sorted, bool)
    assert_type(value.map_get("a"), qe.Expr)
    assert_type(value.map_keys().list_length(), qe.Expr)
    assert_type(value.map_values().list_element(0), qe.Expr)
