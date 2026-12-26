"""Joins copy the texts of their build side for each row that has a partner. The build side has many batches here, so that the
rows of a result come from several of them."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

BUILD = 500
PROBE = 6000  # More than one batch of the result.
TEXTS = {
    "short": lambda k: f"t{k % 7}",
    "empty and long": lambda k: "" if k % 3 else f"é{k} " * (k % 40),
    "with NULLs": lambda k: None if k % 5 == 0 else f"text {k}",
    "all empty": lambda k: "",
    "all NULL": lambda k: None,
    "NULLs in one batch": lambda k: None if 100 <= k < 150 else str(k),
}
TYPES = {"text": pa.string(), "large text": pa.large_string(), "bytes": pa.binary(), "large bytes": pa.large_binary()}


def build_side(type_, batch, texts=TEXTS):
    def cell(text):
        return text.encode() if text is not None and "binary" in str(type_) else text

    columns = {name: pa.array([cell(text(k)) for k in range(BUILD)], type_) for name, text in texts.items()}
    table = pa.table({"k": pa.array(range(BUILD), pa.int64()), **columns})
    return pa.Table.from_batches(table.to_batches(max_chunksize=batch))


@pytest.mark.parametrize("how", ["inner", "left", "full"])
@pytest.mark.parametrize("batch", [1, 50, BUILD])
@pytest.mark.parametrize("kind", TYPES)
def test_each_type(kind, batch, how):
    build = build_side(TYPES[kind], batch)
    keys = [(i * 7919) % (BUILD + 40) for i in range(PROBE)]  # Some have no partner, and in a full join some build rows neither.
    keys = [k for k in keys if k != 7]
    probe = pa.table({"p": pa.array(keys, pa.int64())})
    rows = build.to_pylist()
    none = dict.fromkeys(TEXTS)
    expected = [{"p": k, **({name: rows[k][name] for name in TEXTS} if k < BUILD else none)} for k in keys if k < BUILD or how != "inner"]
    expected += [{"p": None, **{name: rows[7][name] for name in TEXTS}}] if how == "full" else []
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        query = s.from_arrow(probe).join(s.from_arrow(build), left_on="p", right_on="k", how=how).select("p", *TEXTS)
        assert pa.table(query.collect()).to_pylist() == expected


def test_texts_longer_than_a_batch_has_room_for():
    """A few long texts are repeated for many rows, and the memory limit has room for a part of the result only."""
    texts = {"long": lambda k: chr(97 + k % 26) * (20_000 if k % 100 == 0 else 3)}
    build = build_side(pa.string(), 50, texts)
    keys = [100 * (i % 5) if i % 4 == 0 else i % BUILD for i in range(3000)]
    lengths = [len(texts["long"](k)) for k in keys]
    with make_runtime(cpu_threads=2, memory_limit=24 << 20) as rt, qe.Session(rt) as s:
        s.register("p", pa.table({"k": keys, "i": range(len(keys))}))
        s.register("b", build)
        result = s.sql("SELECT sum(length(long)) AS n, sum(length(long) * i) AS m, max(long) AS most FROM p JOIN b ON p.k = b.k").collect()
        assert pa.table(result).to_pylist() == [
            {"n": sum(lengths), "m": sum(n * i for i, n in enumerate(lengths)), "most": max(texts["long"](k) for k in keys)}]
