// SPDX-License-Identifier: MIT
// Native tests for vector similarity, distance, inner product, and L2 norm on numeric lists:
// layouts (sliced/offset columns, LargeList, selection vectors, scalar packed lists),
// constant vs varying operands, Float32/Float64 edge cases, cancellation, and budget limits.
#include <cmath>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "expression.h"
#include "kernels_visit.h"
#include "memory.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"

using namespace quixote;

namespace {

std::shared_ptr<Runtime> MakeTestRuntime() {
  RuntimeOptions opts;
  opts.cpu_threads = 2;
  opts.io_threads = 1;
  opts.memory_limit = 256ULL << 20;
  return Runtime::Make(opts);
}

Batch MakeFloat32ListBatch(const Type& list_type, const std::vector<std::vector<float>>& rows,
                           const std::vector<bool>& valid_rows, uint64_t id_base = 0, uint64_t row_offset = 0) {
  auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1ULL << 30);
  const Schema schema{{{"id", Type::Int64, false}, {"v", list_type, true}}, {}};
  const size_t n = rows.size();

  std::vector<int64_t> ids(n);
  for (size_t i = 0; i < n; ++i) ids[i] = static_cast<int64_t>(id_base + i);
  detail::Column id_col;
  id_col.values = detail::Buffer::Copy(budget, std::as_bytes(std::span(ids)));
  id_col.offset = row_offset;

  std::vector<float> flat;
  std::vector<uint64_t> ends;
  ends.reserve(n + 1);
  ends.push_back(0);
  bool has_nulls = false;
  std::vector<uint8_t> validity((n + 7) / 8, 0);
  for (size_t r = 0; r < n; ++r) {
    if (valid_rows[r]) {
      validity[r / 8] |= static_cast<uint8_t>(1u << (r % 8));
      flat.insert(flat.end(), rows[r].begin(), rows[r].end());
    } else {
      has_nulls = true;
    }
    ends.push_back(flat.size());
  }

  detail::Column list_col;
  list_col.offset = row_offset;
  list_col.offset_width = static_cast<uint8_t>(list_type.offset_width());
  if (list_col.offset_width == 8) {
    list_col.offsets = detail::Buffer::Copy(budget, std::as_bytes(std::span(ends)));
  } else {
    std::vector<int32_t> ends32(ends.size());
    for (size_t i = 0; i < ends.size(); ++i) ends32[i] = static_cast<int32_t>(ends[i]);
    list_col.offsets = detail::Buffer::Copy(budget, std::as_bytes(std::span(ends32)));
  }
  if (has_nulls) list_col.validity = detail::Buffer::Copy(budget, std::as_bytes(std::span(validity)));
  // Add a non-zero element child offset when row_offset > 0 to exercise nested offsets too.
  const uint64_t elem_offset = row_offset ? 3 : 0;
  std::vector<float> padded(elem_offset, -999.0f);
  padded.insert(padded.end(), flat.begin(), flat.end());
  list_col.children = detail::NestedColumns::Make(budget, list_type, flat.size(), [&](size_t) {
    detail::Column elem;
    elem.values = detail::Buffer::Copy(budget, std::as_bytes(std::span(padded)));
    elem.offset = elem_offset;
    return elem;
  });

  std::vector<detail::Column> cols;
  cols.push_back(std::move(id_col));
  cols.push_back(std::move(list_col));
  return detail::MakeBatch(budget, schema, n - row_offset, cols);
}

std::vector<double> ReadDoubles(const Table& tbl, size_t col) {
  std::vector<double> out;
  const Type type = tbl.schema().fields[col].type;
  for (const auto& batch : tbl.batches()) {
    const auto cols = detail::Columns(batch);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      if (type == Type::Float32) {
        float v;
        std::memcpy(&v, cols[col].values.data() + (cols[col].offset + r) * sizeof(float), sizeof(float));
        out.push_back(static_cast<double>(v));
      } else {
        double v;
        std::memcpy(&v, cols[col].values.data() + (cols[col].offset + r) * sizeof(double), sizeof(double));
        out.push_back(v);
      }
    }
  }
  return out;
}

void TestLayoutsAndLargeLists() {
  auto rt = MakeTestRuntime();
  Session s(rt, 64ULL << 20);

  std::vector<std::vector<float>> vecs = {
      {1.0f, 0.0f, 0.0f},
      {0.6f, 0.8f, 0.0f},
      {0.0f, 0.0f, 0.0f},
      {-0.6f, -0.8f, 0.0f},
      {3.0f, 4.0f, 0.0f},
  };
  std::vector<bool> valid = {true, true, false, true, true};

  for (const Type& lt : {Type::List(Type::Float32), Type::LargeList(Type::Float32)}) {
    // row_offset=1 (with child elem_offset=3) exercises non-zero list and child offsets.
    Batch sliced = MakeFloat32ListBatch(lt, vecs, valid, /*id_base=*/0, /*row_offset=*/1);
    s.RegisterTable("t", Table::FromBatches(sliced.schema(), {sliced}));

    // Filter creates a non-trivial selection vector over the sliced batch.
    const auto tbl = s.Sql(
        "SELECT id, "
        "list_cosine_similarity(v, [0.6, 0.8, 0.0]) AS cs_r, "
        "list_cosine_similarity([0.6, 0.8, 0.0], v) AS cs_l, "
        "list_cosine_distance(v, [0.6, 0.8, 0.0]) AS cd, "
        "list_distance(v, [0.6, 0.8, 0.0]) AS dist, "
        "list_norm(v) AS nrm "
        "FROM t WHERE id <> 2 ORDER BY id").Collect();
    const auto cs_r = ReadDoubles(tbl, 1);
    const auto cs_l = ReadDoubles(tbl, 2);
    const auto cd = ReadDoubles(tbl, 3);
    const auto dist = ReadDoubles(tbl, 4);
    const auto nrm = ReadDoubles(tbl, 5);
    CHECK(cs_r.size() == 3);
    CHECK(std::abs(cs_r[0] - 1.0) < 1e-6);
    CHECK(std::abs(cs_l[0] - 1.0) < 1e-6);
    CHECK(cd[0] == 0.0);
    CHECK(std::abs(dist[0] - 0.0) < 1e-6);
    CHECK(std::abs(nrm[0] - 1.0) < 1e-6);

    CHECK(std::abs(cs_r[1] - (-1.0)) < 1e-6);
    CHECK(std::abs(cd[1] - 2.0) < 1e-6);
    CHECK(std::abs(cs_r[2] - 1.0) < 1e-6);
    CHECK(cd[2] == 0.0);
    CHECK(std::abs(nrm[2] - 5.0) < 1e-6);
  }
}

void TestScalarFallbackAndCrossJoinBroadcast() {
  auto rt = MakeTestRuntime();
  Session s(rt, 64ULL << 20);

  // 1-element ListPack hits ReadPlaces() with a scalar packed_fields[0] vector.
  {
    const auto tbl = s.Sql(
        "SELECT list_inner_product(CAST([x] AS FLOAT[]), CAST([2.5] AS FLOAT[])) AS ip, "
        "list_cosine_similarity(CAST([x] AS FLOAT[]), CAST([x] AS FLOAT[])) AS cs, "
        "list_norm(CAST([x] AS FLOAT[])) AS n "
        "FROM (VALUES (2.0), (-3.0)) AS t(x)").Collect();
    const auto ip = ReadDoubles(tbl, 0);
    const auto cs = ReadDoubles(tbl, 1);
    const auto n = ReadDoubles(tbl, 2);
    CHECK(ip.size() == 2);
    CHECK(std::abs(ip[0] - 5.0) < 1e-6);
    CHECK(std::abs(ip[1] - (-7.5)) < 1e-6);
    CHECK(cs[0] == 1.0 && cs[1] == 1.0);
    CHECK(std::abs(n[0] - 2.0) < 1e-6 && std::abs(n[1] - 3.0) < 1e-6);
  }

  // CROSS JOIN with a single query vector exercises CachedNormSq reuse across rows.
  {
    const auto tbl = s.Sql(
        "WITH q AS (SELECT CAST([3, 4] AS DOUBLE[]) AS qv), "
        "     d AS (SELECT x, CAST([x, x + 1] AS DOUBLE[]) AS dv FROM range(1, 5) AS r(x)) "
        "SELECT d.x, list_cosine_similarity(d.dv, q.qv) AS cs, list_cosine_distance(d.dv, q.qv) AS cd "
        "FROM d, q ORDER BY d.x").Collect();
    const auto cs = ReadDoubles(tbl, 1);
    const auto cd = ReadDoubles(tbl, 2);
    CHECK(cs.size() == 4);
    // Verify independent expected cosine similarity and distance for every varying row.
    CHECK(cs[2] == 1.0);
    CHECK(cd[2] == 0.0);
    for (size_t i = 0; i < 4; ++i) {
      const double x = static_cast<double>(i + 1);
      const double expected = (3.0 * x + 4.0 * (x + 1.0)) / (5.0 * std::sqrt(x * x + (x + 1.0) * (x + 1.0)));
      CHECK(std::abs(cs[i] - expected) < 1e-12);
      CHECK(std::abs(cd[i] - (1.0 - expected)) < 1e-12);
    }
  }
}

void TestSignbitAndClamping() {
  auto rt = MakeTestRuntime();
  Session s(rt, 64ULL << 20);

  // list_negative_inner_product([], []) returns -0.0 in both FLOAT and DOUBLE (matching DuckDB).
  const auto tbl = s.Sql(
      "SELECT list_negative_inner_product(CAST([] AS FLOAT[]), CAST([] AS FLOAT[])) AS nf, "
      "list_negative_inner_product(CAST([] AS DOUBLE[]), CAST([] AS DOUBLE[])) AS nd").Collect();
  const auto nf = ReadDoubles(tbl, 0);
  const auto nd = ReadDoubles(tbl, 1);
  CHECK(nf[0] == 0.0 && std::signbit(nf[0]));
  CHECK(nd[0] == 0.0 && std::signbit(nd[0]));

  // Identical 384-d float vectors clamp cleanly to sim=1.0 and dist=0.0 (never negative cosine distance).
  constexpr size_t kDim = 384;
  std::vector<std::vector<float>> rows(16, std::vector<float>(kDim));
  for (size_t r = 0; r < rows.size(); ++r) {
    for (size_t d = 0; d < kDim; ++d) {
      rows[r][d] = static_cast<float>(std::sin(static_cast<double>(r * 131 + d * 17 + 1)));
    }
  }
  Batch batch = MakeFloat32ListBatch(Type::List(Type::Float32), rows, std::vector<bool>(rows.size(), true));
  s.RegisterTable("emb", Table::FromBatches(batch.schema(), {batch}));
  const auto same = s.Sql(
      "SELECT list_cosine_similarity(v, v) AS sim, list_cosine_distance(v, v) AS dist FROM emb").Collect();
  const auto sims = ReadDoubles(same, 0);
  const auto dists = ReadDoubles(same, 1);
  CHECK(sims.size() == rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    CHECK(sims[i] == 1.0);
    CHECK(dists[i] == 0.0 && !std::signbit(dists[i]));
  }

  // Distinct proportional FLOAT vectors whose dot / sqrt(na * nb) rounds to 1.0000001f (> 1.0f) before clamping.
  const auto prop = s.Sql(
      "SELECT list_cosine_similarity(CAST([4097, 4099] AS FLOAT[]), CAST([4097 * 5, 4099 * 5] AS FLOAT[])) AS sim, "
      "       list_cosine_distance(CAST([4097, 4099] AS FLOAT[]), CAST([4097 * 5, 4099 * 5] AS FLOAT[])) AS dist")
                        .Collect();
  const auto psim = ReadDoubles(prop, 0);
  const auto pdist = ReadDoubles(prop, 1);
  CHECK(psim[0] == 1.0);
  CHECK(pdist[0] == 0.0 && !std::signbit(pdist[0]));

  // Extreme magnitudes: list_distance scales like list_norm; tiny-product cosine preserves non-zero similarity.
  const auto ext = s.Sql(
      "SELECT list_distance([1e200], [0.0]) AS d_big, "
      "       list_norm([1e200]) AS n_big, "
      "       list_distance([1e-200], [0.0]) AS d_small, "
      "       list_norm([1e-200]) AS n_small, "
      "       list_distance([1e300], [1e300]) AS d_zero, "
      "       list_distance([1e308], [-1e308]) AS d_inf, "
      "       list_cosine_similarity(CAST([2e-19, 0] AS FLOAT[]), CAST([2e-29, 2e-19] AS FLOAT[])) AS c_tiny_f, "
      "       list_cosine_similarity(CAST([2e-19, 0] AS FLOAT[]), CAST([0, 2e-19] AS FLOAT[])) AS c_orth_f, "
      "       list_cosine_similarity([2e-154, 0.0], [2e-164, 2e-154]) AS c_tiny_d, "
      "       list_cosine_similarity([2e-154, 0.0], [0.0, 2e-154]) AS c_orth_d")
                       .Collect();
  CHECK(ReadDoubles(ext, 0)[0] == ReadDoubles(ext, 1)[0]);
  CHECK(ReadDoubles(ext, 2)[0] == ReadDoubles(ext, 3)[0]);
  CHECK(ReadDoubles(ext, 4)[0] == 0.0);
  CHECK(std::isinf(ReadDoubles(ext, 5)[0]));
  CHECK(std::abs(ReadDoubles(ext, 6)[0] - 1e-10) < 1e-15);
  CHECK(ReadDoubles(ext, 7)[0] == 0.0);
  CHECK(std::abs(ReadDoubles(ext, 8)[0] - 1e-10) < 1e-22);
  CHECK(ReadDoubles(ext, 9)[0] == 0.0);

  // Mixed-magnitude FLOAT vectors reaching the scaling fallback keep small contributions via double accumulation.
  std::vector<float> mixed_a(kDim, 1e16f);
  mixed_a[0] = 1e20f;
  std::vector<float> mixed_b(kDim, 0.0f);
  mixed_b[0] = 1e20f;
  std::vector<float> mixed_z(kDim, 0.0f);
  Batch mixed_batch = MakeFloat32ListBatch(Type::List(Type::Float32), {mixed_a, mixed_b, mixed_z}, {true, true, true});
  s.RegisterTable("mixed_vec", Table::FromBatches(mixed_batch.schema(), {mixed_batch}));
  const auto mixed = s.Sql(
      "SELECT list_norm(a.v) AS na, "
      "       list_distance(a.v, z.v) AS da, "
      "       list_cosine_similarity(a.v, b.v) AS sim, "
      "       list_cosine_distance(a.v, b.v) AS cdist "
      "FROM mixed_vec a, mixed_vec b, mixed_vec z "
      "WHERE a.id = 0 AND b.id = 1 AND z.id = 2")
                         .Collect();
  const double want_norm = static_cast<double>(static_cast<float>(1e20 * std::sqrt(1.0 + 383.0 * 1e-8)));
  const double want_sim = static_cast<double>(static_cast<float>(1.0 / std::sqrt(1.0 + 383.0 * 1e-8)));
  const double want_cdist = static_cast<double>(1.0f - static_cast<float>(want_sim));
  CHECK(ReadDoubles(mixed, 0)[0] == want_norm);
  CHECK(ReadDoubles(mixed, 1)[0] == want_norm);
  CHECK(ReadDoubles(mixed, 2)[0] == want_sim && want_sim < 1.0);
  CHECK(ReadDoubles(mixed, 3)[0] == want_cdist && want_cdist > 1e-6);
}

void TestConstantQueryVectorDoesNotBlowMemoryBudget() {
  auto rt = MakeTestRuntime();
  Session s(rt, 64ULL << 20);

  // Build 20,000 rows of 384-d FLOAT[] embeddings across 10 batches of 2,000 rows.
  // Evaluating the 384-float query literal once uses ~1.5 KiB instead of gathering 2,000 copies per batch.
  constexpr size_t kDim = 384;
  constexpr size_t kBatchRows = 2000;
  constexpr size_t kBatches = 10;
  std::vector<Batch> batches;
  batches.reserve(kBatches);
  for (size_t b = 0; b < kBatches; ++b) {
    std::vector<std::vector<float>> rows(kBatchRows, std::vector<float>(kDim));
    for (size_t r = 0; r < kBatchRows; ++r) {
      const float base = static_cast<float>((b * kBatchRows + r) % 97) * 0.01f;
      for (size_t d = 0; d < kDim; ++d) rows[r][d] = base + static_cast<float>(d % 7) * 0.1f;
    }
    batches.push_back(
        MakeFloat32ListBatch(Type::List(Type::Float32), rows, std::vector<bool>(kBatchRows, true), b * kBatchRows));
  }
  const Schema docs_schema = batches[0].schema();
  s.RegisterTable("docs", Table::FromBatches(docs_schema, std::move(batches)));

  std::string lit = "[";
  std::string param_list = "[";
  std::vector<Value> f32_params;
  std::vector<Value> f64_params;
  f32_params.reserve(kDim);
  f64_params.reserve(kDim);
  for (size_t d = 0; d < kDim; ++d) {
    if (d) {
      lit += ",";
      param_list += ",";
    }
    const float val = (d % 2 == 0) ? 0.5f : -0.25f;
    lit += (d % 2 == 0) ? "0.5" : "-0.25";
    param_list += "$" + std::to_string(d + 1);
    f32_params.push_back(Value::Float32(val));
    f64_params.push_back(Value::Float64(static_cast<double>(val)));
  }
  lit += "]";
  param_list += "]";

  const auto top = s.Sql(
      "SELECT id, list_cosine_similarity(v, " + lit + ") AS score "
      "FROM docs ORDER BY score DESC NULLS LAST, id LIMIT 10")
                       .Collect({.memory_limit = 8ULL << 20});
  CHECK(top.num_rows() == 10);
  const auto want_scores = ReadDoubles(top, 1);

  // Parameterized query vector lists (both FLOAT and CAST(DOUBLE[] AS FLOAT[])) also stay on the single-eval path.
  const auto top_p32 = s.Sql(
      "SELECT id, list_cosine_similarity(v, " + param_list + ") AS score "
      "FROM docs ORDER BY score DESC NULLS LAST, id LIMIT 10",
      f32_params)
                           .Collect({.memory_limit = 8ULL << 20});
  CHECK(ReadDoubles(top_p32, 1) == want_scores);

  const auto top_p64 = s.Sql(
      "SELECT id, list_cosine_similarity(v, CAST(" + param_list + " AS FLOAT[])) AS score "
      "FROM docs ORDER BY score DESC NULLS LAST, id LIMIT 10",
      f64_params)
                           .Collect({.memory_limit = 8ULL << 20});
  CHECK(ReadDoubles(top_p64, 1) == want_scores);

  // Typed NULL list parameter stays FLOAT and returns NULL for every row.
  const auto null_param = s.Sql(
      "SELECT list_cosine_similarity(v, $1) AS score FROM docs WHERE id = 7",
      {Value::Null(Type::List(Type::Float32))})
                              .Collect();
  CHECK(null_param.num_rows() == 1);
  CHECK(null_param.schema().fields[0].type == Type::Float32);
  const auto& null_col = detail::Columns(null_param.batches()[0])[0];
  CHECK(null_col.validity.data() != nullptr);
  CHECK(!detail::bits::GetBit(reinterpret_cast<const uint8_t*>(null_col.validity.data()), null_col.offset));

  // Scalar subquery query vector returns exact self-similarity 1.0 for id = 7.
  const auto subq = s.Sql(
      "SELECT id, list_cosine_similarity(v, (SELECT v FROM docs WHERE id = 7)) AS score "
      "FROM docs WHERE id = 7")
                        .Collect();
  CHECK(subq.num_rows() == 1);
  CHECK(ReadDoubles(subq, 1)[0] == 1.0);

  // Under a tight budget, a dimension mismatch against a large constant list whose elements still need
  // conversion reports Invalid (not ResourceLimit), and an element conversion failure is still preserved.
  std::vector<std::vector<float>> bad_rows(kBatchRows, std::vector<float>(kDim, 1.0f));
  bad_rows[kBatchRows - 1].pop_back();  // 383 != 384 on the last row
  Batch bad_batch = MakeFloat32ListBatch(Type::List(Type::Float32), bad_rows, std::vector<bool>(kBatchRows, true));
  s.RegisterTable("bad_docs", Table::FromBatches(bad_batch.schema(), {bad_batch}));
  const auto bad_dim_query =
      s.Sql("SELECT list_cosine_similarity(v, CAST(" + param_list + " AS FLOAT[])) FROM bad_docs", f64_params);
  bool got_invalid = false;
  try {
    (void)bad_dim_query.Collect({.memory_limit = 4ULL << 20});
  } catch (const EngineError& e) {
    got_invalid = (e.code() == ErrorCode::Invalid &&
                   std::string_view(e.what()).find("list dimensions must be equal") != std::string_view::npos);
  }
  CHECK(got_invalid);

  std::vector<Value> bad_cast_params(kDim, Value::Utf8("1.0"));
  bad_cast_params[0] = Value::Utf8("not_a_float");
  const auto bad_cast_query =
      s.Sql("SELECT list_cosine_similarity(v, CAST(" + param_list + " AS FLOAT[])) FROM bad_docs", bad_cast_params);
  bool got_cast_error = false;
  try {
    (void)bad_cast_query.Collect({.memory_limit = 4ULL << 20});
  } catch (const EngineError& e) {
    got_cast_error = (e.code() == ErrorCode::Invalid &&
                      std::string_view(e.what()).find("list dimensions must be equal") == std::string_view::npos);
  }
  CHECK(got_cast_error);
}

void TestCancellationOnEveryOp() {
  auto rt = MakeTestRuntime();
  Session s(rt, 64ULL << 20);

  const Type list_type = Type::List(Type::Float32);
  Batch batch = MakeFloat32ListBatch(list_type, {{1.0f, 2.0f, 3.0f}}, {true});
  const Schema schema = batch.schema();

  const std::vector<Expr> ops{
      detail::ExprAccess::ListVector(Col("v"), Col("v"), detail::kVecInnerProduct),
      detail::ExprAccess::ListVector(Col("v"), Col("v"), detail::kVecNegativeInnerProduct),
      detail::ExprAccess::ListVector(Col("v"), Col("v"), detail::kVecCosineSimilarity),
      detail::ExprAccess::ListVector(Col("v"), Col("v"), detail::kVecCosineDistance),
      detail::ExprAccess::ListVector(Col("v"), Col("v"), detail::kVecDistance),
      detail::ExprAccess::ListVector(Col("v"), detail::kVecNorm),
  };

  size_t stopped = 0;
  const auto run = detail::RuntimeAccess::Start(s, [&](detail::QueryState& query, size_t) {
    const auto evaluate = [&](const Expr& fn) {
      const auto plan = detail::BindSelect(detail::BindInput(schema), {fn});
      detail::BudgetResource resource(query.budget());
      detail::KernelScratch scratch(&resource);
      scratch.query = &query;
      (void)detail::Evaluate(scratch, *plan.values.front(), detail::Columns(batch), 0, 1, {});
    };
    for (const auto& op : ops) evaluate(op);
    query.Cancel();
    for (const auto& op : ops) {
      try {
        evaluate(op);
      } catch (const EngineError& e) {
        stopped += (e.code() == ErrorCode::Cancelled);
      }
    }
    return detail::InvokeResult::Finished;
  });
  try {
    run->Wait();
  } catch (const EngineError&) {
  }
  CHECK(stopped == ops.size());
}

}  // namespace

int main() {
  RUN(TestLayoutsAndLargeLists());
  RUN(TestScalarFallbackAndCrossJoinBroadcast());
  RUN(TestSignbitAndClamping());
  RUN(TestConstantQueryVectorDoesNotBlowMemoryBudget());
  RUN(TestCancellationOnEveryOp());
}
