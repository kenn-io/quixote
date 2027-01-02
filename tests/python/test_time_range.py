"""TIME range validation for Arrow tables and Parquet files."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1, memory_limit="128 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="64 MiB") as session:
            yield session


@pytest.mark.parametrize(
    "arrow_type,int_type,bad_values,day",
    [
        (pa.time32("s"), pa.int32(), [-1, 86_400], 86_400),
        (pa.time32("ms"), pa.int32(), [-5, 86_400_000], 86_400_000),
        (pa.time64("us"), pa.int64(), [-5, 86_400_000_000, 86_800_999_950], 86_400_000_000),
        (pa.time64("ns"), pa.int64(), [-1, 86_400_000_000_000], 86_400_000_000_000),
    ],
)
def test_arrow_time_range(session, arrow_type, int_type, bad_values, day):
    valid = pa.array([0, day - 1, None], type=int_type).cast(arrow_type, safe=False)
    out = pa.table(session.from_arrow(pa.table({"t": valid})).collect())
    assert out.num_rows == 3

    for bad in bad_values:
        arr = pa.array([0, bad], type=int_type).cast(arrow_type, safe=False)
        with pytest.raises(ValueError, match="TIME values must be within a day"):
            session.from_arrow(pa.table({"t": arr})).collect()

    # Nested struct and list TIME values must also be validated.
    bad_arr = pa.array([0, bad_values[-1]], type=int_type).cast(arrow_type, safe=False)
    nested_struct = pa.StructArray.from_arrays([bad_arr], names=["t"])
    with pytest.raises(ValueError, match="TIME values must be within a day"):
        session.from_arrow(pa.table({"s": nested_struct})).collect()

    nested_list = pa.ListArray.from_arrays(pa.array([0, 2], type=pa.int32()), bad_arr)
    with pytest.raises(ValueError, match="TIME values must be within a day"):
        session.from_arrow(pa.table({"xs": nested_list})).collect()


@pytest.mark.parametrize(
    "arrow_type,int_type,bad_value,day",
    [
        (pa.time32("ms"), pa.int32(), -5, 86_400_000),
        (pa.time32("ms"), pa.int32(), 86_400_000, 86_400_000),
        (pa.time64("us"), pa.int64(), -5, 86_400_000_000),
        (pa.time64("us"), pa.int64(), 86_800_999_950, 86_400_000_000),
        (pa.time64("ns"), pa.int64(), 86_400_000_000_000, 86_400_000_000_000),
    ],
)
def test_parquet_time_range(session, tmp_path, arrow_type, int_type, bad_value, day):
    ok_path = tmp_path / "ok.parquet"
    ok_arr = pa.array([0, day - 1, None], type=int_type).cast(arrow_type, safe=False)
    pq.write_table(pa.table({"t": ok_arr}), ok_path)
    assert pa.table(session.scan_parquet(ok_path).collect()).num_rows == 3

    for use_dictionary in (False, True):
        bad_path = tmp_path / f"bad_{int(use_dictionary)}.parquet"
        bad_arr = pa.array([0, bad_value], type=int_type).cast(arrow_type, safe=False)
        pq.write_table(pa.table({"t": bad_arr}), bad_path, use_dictionary=use_dictionary)
        with pytest.raises(ValueError, match="TIME values must be within a day"):
            session.scan_parquet(bad_path).collect()
        # Metadata-only MIN/MAX must also reject out-of-range TIME values.
        with pytest.raises(ValueError, match="TIME values must be within a day"):
            session.sql(f"SELECT min(t), max(t) FROM read_parquet('{bad_path}')").collect()

    # Nested Parquet TIME column must also be rejected.
    nested_path = tmp_path / "bad_nested.parquet"
    bad_arr = pa.array([0, bad_value], type=int_type).cast(arrow_type, safe=False)
    pq.write_table(pa.table({"s": pa.StructArray.from_arrays([bad_arr], names=["t"])}), nested_path)
    with pytest.raises(ValueError, match="TIME values must be within a day"):
        session.scan_parquet(nested_path).collect()
