# SPDX-License-Identifier: MIT
"""Dictionary columns inside of null records. PyArrow leaves index 0 there, also if the dictionary has no values."""

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

TEXTS = pa.dictionary(pa.int32(), pa.string())
RECORD = pa.struct([("f", TEXTS)])


def collect(column):
    return pa.table(qe.from_arrow(pa.table({"r": column})).collect())["r"].to_pylist()


@pytest.mark.parametrize(
    ("type", "rows"),
    [
        (RECORD, [None, None]),
        (RECORD, [None, {"f": None}]),
        (RECORD, [None, {"f": "a"}, None, {"f": "b"}]),
        (pa.struct([("f", pa.dictionary(pa.int8(), pa.int64()))]), [None]),
        (pa.struct([pa.field("f", TEXTS, nullable=False)]), [None]),
        (pa.struct([("inner", RECORD)]), [None, {"inner": None}, {"inner": {"f": None}}]),
        (pa.list_(RECORD), [[None], None, [], [None, {"f": None}]]),
        (pa.struct([("items", pa.list_(RECORD))]), [None, {"items": [None]}]),
        (pa.struct([("pair", pa.list_(TEXTS, 2))]), [None, {"pair": None}, {"pair": [None, None]}]),
        (pa.list_(RECORD, 2), [None, [None, {"f": None}]]),
    ],
)
def test_null_records_hide_their_dictionary_fields(type, rows):
    assert collect(pa.array(rows, type)) == rows


def test_slices_of_null_records():
    records = pa.array([None] * 20 + [{"f": None}], RECORD)
    assert collect(records.slice(9, 3)) == [None] * 3
    assert collect(records.slice(19)) == [None, {"f": None}]
    pairs = pa.array([None] * 20 + [{"pair": [None, None]}], pa.struct([("pair", pa.list_(TEXTS, 2))]))
    assert collect(pairs.slice(9, 3)) == [None] * 3
    assert collect(pairs.slice(19)) == [None, {"pair": [None, None]}]


@pytest.mark.parametrize("nullable", [True, False])
def test_null_records_can_be_written(nullable, tmp_path):
    column = pa.array([None], pa.struct([pa.field("f", TEXTS, nullable=nullable)]))
    qe.from_arrow(pa.table({"r": column})).write_parquet(tmp_path / "r.parquet")
    assert pq.read_table(tmp_path / "r.parquet")["r"].to_pylist() == [None]


@pytest.mark.parametrize("wrong", [0, 1, 2])
def test_an_index_that_a_row_shows_must_be_in_range(wrong):
    values = pa.DictionaryArray.from_arrays(
        pa.array([9 if row == wrong else 0 for row in range(3)], pa.int32()), pa.array(["a"]), safe=False)
    records = pa.StructArray.from_arrays([values], ["f"], mask=pa.array([False, True, False]))
    if wrong == 1:
        assert collect(records) == [{"f": "a"}, None, {"f": "a"}]
    else:
        with pytest.raises(ValueError, match="dictionary index out of range"):
            collect(records)
