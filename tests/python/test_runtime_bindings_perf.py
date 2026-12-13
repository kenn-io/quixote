"""Python profile exports are independent snapshots of the completed work."""
import json

import pyarrow as pa
import pytest

import quixote as qe


def test_profile_exports_own_their_data():
    alias = 'résultat\x00"\\\n'
    with qe.Runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.record_batch({"k": [1, 2, 2]}))
        right = session.from_arrow(pa.record_batch({"k": [2]}))
        query = left.join(right, on="k").select(qe.col("k").alias(alias))
        profile = query.collect(profile=True).profile
        assert runtime.stats()["working_live_bytes"] == 0

    expected = json.loads(profile.to_json())
    data = profile.to_dict()
    operators, spans = profile.operators, profile.spans
    assert operators == expected["operators"]
    assert spans == expected["spans"]
    operators[0].clear()
    spans[0]["name"] = "edited"
    assert data == expected
    assert profile.operators == expected["operators"]
    assert profile.spans == expected["spans"]
    del profile
    assert runtime.stats()["held_bytes"] == 0
    project, = (op for op in data["operators"] if op["parent_id"] is None)
    assert project["name"] == "Project"
    assert project["detail"] == alias
    assert project["rows_out"] == 2
    assert data["spans"][0]["name"] == "Query"
    assert any(span["name"] == "HashJoin.Probe" for span in data["spans"])


@pytest.mark.parametrize("cancel", [True, False])
def test_profile_after_stream_cancellation_or_error(cancel):
    with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(pa.record_batch({"x": [1, 2, 3]}))
        if cancel:
            stream = source.select(qe.col("x") + 1).stream(profile=True)
            session.cancel()
            with pytest.raises(qe.CancelledError):
                next(stream)
        else:
            query = session.sql("SELECT 10 % (x - 2) AS r FROM t", tables={"t": source})
            stream = query.stream(profile=True)
            with pytest.raises(ValueError, match="invalid modulo"):
                next(stream)
        stream.close()
        assert runtime.stats()["working_live_bytes"] == 0
        profile = stream.profile
    data = profile.to_dict()
    assert data == json.loads(profile.to_json())
    assert profile.operators == data["operators"]
    assert profile.spans == data["spans"]
    assert data["spans"][0]["parent_span_id"] == 0
    assert any(op["name"] == "Project" for op in data["operators"])
