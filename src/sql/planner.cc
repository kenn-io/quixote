// SPDX-License-Identifier: MIT
#include "sql/rewrite.h"
#include "sql/cardinality.h"
#include "sql/diagnostics.h"
#include "sql/functions_catalog.h"
#include "sql/information_schema.h"
#include "sql/interval.h"
#include "sql/join_order.h"
#include "batch.h"
#include "expression.h"
#include "memory.h"
#include "nested.h"
#include "query.h"
#include "runtime.h"
#include "scan.h"
#include "scan_predicate.h"
#include "shared_subplan.h"
#include "table_function.h"
#include "utf8_check.h"
#include "value.h"
#include "window.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <cctype>
#include <cstring>
#include <exception>
#include <limits>
#include <list>
#include <numeric>
#include <ranges>
#include <sstream>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>

namespace quixote::sql {

// SELECT key FROM source GROUP BY key HAVING ... before the final
// projection drops the aggregates. Column positions identify the same
// input across separate aliases of a catalog object.
using SourceAggregate = std::pair<detail::Op, size_t>;
struct GroupedKeys {
  uint64_t object;
  size_t column;
  std::string key;
  std::map<SourceAggregate, std::string> values;
  Query groups;
};

// Keep both inputs with their projected join keys, after any one-sided
// ON filters. Only the preserved input supplies rows with no match.
struct OuterJoin {
  Relation preserved, matches;
  std::vector<std::string> preserved_keys, match_keys;
  Query joined;
};

// One join of two inputs as written, or the tables that inner joins connect. It describes a relation as
// long as `joined` is still the query of that relation.
struct JoinInputs {
  // Null for inner joins with ON. Those can have any number of inputs, and `on` has all of their conditions.
  std::optional<JoinType> type;
  std::vector<Relation> inputs;
  std::vector<ExprAst> on;
  std::vector<std::string> using_columns;
  Position pos{};
  bool was_full = false;  // written as FULL JOIN; WHERE needs fewer of its rows
  bool asof = false;
  bool unmatched = false;  // Of a LEFT or RIGHT JOIN only the rows without a match are left, see LeavesUnmatched.
  std::optional<Query> joined;
  // The columns as the join made them. PlanUnnestJoin gives those of the relation other names and another order.
  std::vector<ColumnRef> columns;
};

// ============================================================================
// Synthetic Tables & Scope Helpers
// ============================================================================

bool SameQuery(const Query& a, const Query& b) {
  return &detail::QueryAccess::Data(a) == &detail::QueryAccess::Data(b);
}

bool ReadsWholeSource(const Relation& rel) { return rel.source && SameQuery(rel.query, rel.source->query); }

Table MakeDummyOneRowTable() {
  Schema schema{{{"__one", Type::Int64, false, {}}}, {}};
  auto budget = std::make_shared<detail::QueryBudget>(
      std::make_shared<detail::MemoryLedger>(), 1024 * 1024);
  auto batch = detail::BuildBatch(budget, schema, 1, [&](size_t) {
    auto buf = detail::MutableBuffer::Allocate(budget, sizeof(int64_t));
    int64_t zero = 0;
    std::memcpy(buf.data(), &zero, sizeof(int64_t));
    return detail::Column{std::move(buf).Freeze()};
  });
  return Table::FromBatches(std::move(schema), {std::move(batch)});
}

Table MakeUtf8Table(std::vector<std::string> col_names, std::vector<std::vector<std::string>> rows,
                    size_t max_column_bytes) {
  Schema schema;
  schema.fields.reserve(col_names.size());
  for (auto& name : col_names) schema.fields.push_back({std::move(name), Type::Utf8, false, {}});
  if (rows.empty()) return Table::FromBatches(std::move(schema), {});
  const size_t nrows = rows.size();
  size_t total_bytes = 64 * 1024;
  for (const auto& r : rows) {
    for (const auto& cell : r) total_bytes += cell.size() + sizeof(int32_t);
  }
  auto budget = std::make_shared<detail::QueryBudget>(
      std::make_shared<detail::MemoryLedger>(), total_bytes * 4 + 1024 * 1024);
  auto batch = detail::BuildBatch(budget, schema, nrows, [&](size_t col_idx) {
    size_t data_bytes = 0;
    for (size_t r = 0; r < nrows; ++r) data_bytes += (col_idx < rows[r].size() ? rows[r][col_idx].size() : 0);
    // The result is Utf8, whose offsets are 32-bit. A column that would not fit
    // is rejected before any copy, so the int32 write cursor below never wraps.
    if (data_bytes > max_column_bytes)
      throw EngineError(ErrorCode::ResourceLimit, "result text column exceeds the 32-bit offset limit");
    auto offsets = detail::MutableBuffer::Allocate(budget, (nrows + 1) * sizeof(int32_t));
    auto values = detail::MutableBuffer::Allocate(budget, std::max<size_t>(1, data_bytes));
    auto* off_ptr = reinterpret_cast<int32_t*>(offsets.data());
    auto* val_ptr = reinterpret_cast<char*>(values.data());
    int32_t cur = 0;
    off_ptr[0] = 0;
    for (size_t r = 0; r < nrows; ++r) {
      const std::string& cell = col_idx < rows[r].size() ? rows[r][col_idx] : std::string{};
      if (!cell.empty()) std::memcpy(val_ptr + cur, cell.data(), cell.size());
      cur += static_cast<int32_t>(cell.size());
      off_ptr[r + 1] = cur;
    }
    return detail::Column{std::move(values).Freeze(), {}, 0, 0, std::move(offsets).Freeze(), 4};
  });
  return Table::FromBatches(std::move(schema), {std::move(batch)});
}

Table TableOfLiterals(Schema schema, std::span<const std::vector<Expr>> rows, uint64_t memory_limit, size_t batch_rows,
                      size_t batch_text) {
  const auto node = [&](size_t r, size_t c) -> const detail::ExprNode& { return detail::ExprAccess::Get(rows[r][c]); };
  for (size_t c = 0; c < schema.fields.size(); ++c)
    for (size_t r = 0; r < rows.size() && !schema.fields[c].nullable; ++r)
      schema.fields[c].nullable = node(r, c).op == detail::Op::TypedNull;
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), memory_limit);
  std::vector<Batch> batches;
  for (size_t begin = 0, end = 0; begin < rows.size(); begin = end) {
    for (size_t text = 0; end < rows.size() && end - begin < batch_rows; ++end) {
      for (size_t c = 0; c < schema.fields.size(); ++c) text += node(end, c).name.size();
      if (text > batch_text && end > begin) break;
    }
    batches.push_back(detail::BuildBatch(budget, schema, end - begin, [&](size_t c) {
      const auto& type = schema.fields[c].type;
      return detail::PackCells(budget, type, end - begin, [&](size_t i) -> detail::CellValue {
        const auto& value = node(begin + i, c);
        if (type.is_nested()) return value.op == detail::Op::Literal ? detail::DecodeCell(type, value.name) : detail::CellValue{};
        return {value.op == detail::Op::Literal, type.id() == TypeId::Decimal128 ? value.decimal : value.value, value.name, {}};
      });
    }));
  }
  return Table::FromBatches(std::move(schema), std::move(batches));
}

std::string TooManyNames(size_t names, size_t columns) {
  return "column alias list has " + std::to_string(names) + " names, but there " + (columns == 1 ? "is" : "are") + " only " +
         std::to_string(columns) + (columns == 1 ? " column" : " columns");
}

namespace {
// The columns of a view or a WITH query that has `names`, where `list` follows the alias of a reference to it.
std::vector<std::string> NamesOfReference(std::vector<std::string> names, const std::vector<std::string>* list) {
  if (!list) return names;
  if (names.size() < list->size()) names.resize(list->size());
  std::ranges::copy(*list, names.begin());
  return names;
}
}  // namespace

namespace {
int64_t Now() {
  return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
int64_t TimeFor(const detail::ActiveStatement& active) {
  const auto* outer = active.Reads();
  return outer ? outer->time_us : Now();
}
}  // namespace

StatementState::StatementState(const detail::ActiveStatement& active, const StatementAst* ast, std::optional<int64_t> time_us)
    : StatementState(active, ast ? ast->text : nullptr, ast ? ast->source_text.size() : 0,
                     detail::CatalogAccess::Get(active.session())->Snapshot(), time_us) {}

StatementState::StatementState(const detail::ActiveStatement& active, std::shared_ptr<const SqlText> text)
    : StatementState(active, text, text->sql().size(), detail::CatalogAccess::Get(active.session())->Snapshot(), {}) {}

StatementState::StatementState(const detail::ActiveStatement& active, std::shared_ptr<const SqlText> text, size_t text_size,
                               detail::CatalogSnapshot catalog, std::optional<int64_t> time_us)
    : active(active), text_size(text_size), catalog(std::move(catalog)), time_us(time_us ? *time_us : TimeFor(active)),
      reads(active.Reads() ? active.Reads() : &own_reads_), given_time_(time_us.has_value()), own_reads_{this->time_us} {
  if (text) texts->Add(std::move(text));
  reads->hosts.push_back(this->catalog.hosts);
  previous_reads_ = active.SetReads(reads);
}

StatementState::~StatementState() {
  active.SetReads(previous_reads_);
  reads->hosts.pop_back();
}

void StatementState::ReadAlone() noexcept {
  active.ReadAlone();
  if (reads == &own_reads_) return;
  if (!given_time_) time_us = own_reads_.time_us = Now();
  own_reads_.hosts.splice(own_reads_.hosts.end(), reads->hosts, std::prev(reads->hosts.end()));
  active.SetReads(reads = &own_reads_);
}

// `given` can be the query of another statement. The place of an error in it is one in that statement, and has to say so.
static void ReadAs(const Query& given, const std::string& name) {
  if (const auto& texts = detail::QueryAccess::Data(given).texts) texts->ReadAs(name);
}

Query RenameToFresh(PlannerState& st, const Query& q, std::string qualifier,
                    std::vector<ColumnRef>& out_cols,
                    const std::vector<std::string>* override_names) {
  const auto unread = detail::QueryAccess::UnreadOf(q);
  const auto& sc = q.schema();
  const size_t named = override_names ? override_names->size() : 0, others = unread ? unread->size() : 0;
  const size_t total = sc.fields.size() + others;
  if (named > total) throw EngineError(ErrorCode::Invalid, TooManyNames(named, total));
  std::vector<Expr> proj;
  proj.reserve(total);
  out_cols.clear();
  out_cols.reserve(total);
  const std::string fq = detail::FoldAscii(qualifier);
  for (size_t i = 0, other = 0; i < total; ++i) {
    std::string phys = st.FreshCol("__c");
    if (other < others && (*unread)[other].place == i) {
      const auto& column = (*unread)[other++];
      // A name with a dot can mean a field of a struct. Nothing else depends on the type.
      auto type = column.is_struct ? Type::Struct({{column.name, Type::Boolean, true, {}}}) : Type::Boolean;
      proj.push_back(detail::ExprAccess::Unreadable(type, column.why).Alias(phys));
      const std::string disp = i < named ? (*override_names)[i] : column.name;
      out_cols.push_back({qualifier, fq, disp, detail::FoldAscii(disp), phys, std::move(type), column.nullable, false});
      out_cols.back().unreadable = {unread, &column};
      continue;
    }
    const auto& f = sc.fields[i - other];
    std::string disp = i < named ? (*override_names)[i] : f.name;
    proj.push_back(Col(f.name).Alias(phys));
    out_cols.push_back({qualifier, fq, disp, detail::FoldAscii(disp), phys, f.type, f.nullable, false});
  }
  return q.Select(std::move(proj));
}

void RequireReadable(const ColumnRef& column, Position pos) {
  if (column.unreadable) Fail(pos, column.unreadable->why, column.unreadable->code);
}

ExprAst FieldOf(const ColumnRef& column, const std::string& field, Position pos) {
  ExprAst value, name, access;
  value.kind = ExprKind::Column;
  value.text = column.name;
  value.physical = column.physical;
  name.kind = ExprKind::String;
  name.text = field;
  access.kind = ExprKind::Call;
  access.text = "struct_field";
  value.pos = name.pos = access.pos = pos;
  access.args = {std::move(value), std::move(name)};
  SetNesting(access);
  return access;
}

const ColumnRef* ResolveColumn(const std::vector<ColumnRef>& cols, std::string_view qualifier,
                               std::string_view name, Position pos, bool allow_missing) {
  const std::string fq = detail::FoldAscii(qualifier);
  const std::string fn = detail::FoldAscii(name);
  const ColumnRef* match = nullptr;
  size_t hits = 0;
  if (!qualifier.empty()) {
    for (const auto& c : cols) {
      if (c.folded_qualifier == fq && c.folded_name == fn) {
        match = &c;
        ++hits;
      }
    }
  } else {
    // Prefer visible columns first (so USING merged column wins cleanly over hidden RHS duplicate).
    for (const auto& c : cols) {
      if (!c.hidden && c.folded_name == fn) {
        match = &c;
        ++hits;
      }
    }
    if (hits == 0) {
      for (const auto& c : cols) {
        if (c.hidden && c.folded_name == fn) {
          match = &c;
          ++hits;
        }
      }
    }
  }
  if (hits == 1) return match;
  if (hits > 1) {
    if (allow_missing) return nullptr;
    Fail(pos, "ambiguous column reference: " +
                  (qualifier.empty() ? std::string(name) : std::string(qualifier) + "." + std::string(name)));
  }
  if (allow_missing) return nullptr;
  Fail(pos, "unknown column: " +
                (qualifier.empty() ? std::string(name) : std::string(qualifier) + "." + std::string(name)));
}

std::string ExprDefaultName(const ExprAst& ast, const std::vector<ColumnRef>& cols) {
  if (ast.kind == ExprKind::Column) {
    if (!ast.physical.empty()) {
      for (const auto& c : cols) if (c.physical == ast.physical) return c.name;
    }
    if (const auto* c = ResolveColumn(cols, ast.qualifier, ast.text, ast.pos, true)) return c->name;
    return ast.text;
  }
  if (ast.kind == ExprKind::Outer) return ast.text;
  // A field that the query wrote as a path, such as t.s.f, or as a column name, if s is a column of the outer query.
  if (ast.kind == ExprKind::Call && ast.text == "struct_field" && ast.args.size() == 2 &&
      (ast.spelling.empty() || !ast.args[1].spelling.empty())) {
    return ast.args[1].text;
  }
  if (!ast.spelling.empty()) {
    std::string s(ast.spelling);
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.front()))) s.erase(s.begin());
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.back()))) s.pop_back();
    if (!s.empty()) return s;
  }
  if (ast.kind == ExprKind::Call) return ast.text;
  return "expr";
}

std::string OutputName(const SelectItemAst& item, const std::vector<ColumnRef>& cols) {
  if (!item.alias.empty()) return item.alias;
  return item.label.empty() ? ExprDefaultName(item.expr, cols) : item.label;
}

// ============================================================================
// Catalog Lookup & Table / FROM Planning
// ============================================================================

static Schema SchemaOfObject(const Session& session, const detail::ActiveStatement& active, const detail::CatalogSnapshot& snapshot,
                             const detail::StoredCatalogObject& obj, bool is_temp,
                             StatementFileCache* shared_files = nullptr, bool metadata_only = false);

namespace {

using detail::KnownFileFormat;

detail::FileFormatSqlHooks FormatHooks(PlannerState& st, std::string_view format, Position pos) {
  auto hooks = detail::CatalogAccess::Get(st.session)->GetFormatHooks(format);
  if (!hooks.scan) {
    const auto label = detail::FileFormatLabel(format);
    Fail(pos, label + " SQL support is not enabled; call Enable" + label + "Sql(session)", ErrorCode::NotImplemented);
  }
  return hooks;
}

bool SameUnreadColumns(const std::shared_ptr<const detail::UnreadColumns>& a,
                       const std::shared_ptr<const detail::UnreadColumns>& b) {
  if (a == b) return true;
  if (!a) return b->empty();
  if (!b) return a->empty();
  return *a == *b;
}

// Each reference gets its own query node, so sharing a scan does not make its readers
// look like one repeated subplan.
Query ScanFiles(PlannerState& st, const detail::FileFormatSqlHooks& hooks, const std::string& format,
                const std::vector<std::string>& paths, const detail::FileScanOptions& options = {}) {
  auto key = std::tuple{format, paths, options};
  auto& files = *st.statement.files;
  if (auto it = files.scans.find(key); it != files.scans.end() && it->second) {
    return detail::QueryAccess::WithUnread(
        detail::QueryAccess::Make(st.session, std::make_shared<detail::Input>(it->second)), it->second->unread());
  }
  if (st.statement.metadata_only) {
    if (auto it = files.schemas.find(key); it != files.schemas.end()) {
      if (it->second.status != StatementFileCache::Inspected::Status::Ok) {
        throw EngineError(ErrorCode::IO, "registered " + format + " file unavailable during statement planning");
      }
      return detail::QueryAccess::WithUnread(
          st.session.FromTable(Table::FromBatches(it->second.schema, {})), it->second.unread);
    }
    try {
      Query q = hooks.scan(st.session, paths, options);
      auto scan = detail::QueryAccess::Data(q).input->scan;
      auto unread = scan ? scan->unread() : detail::QueryAccess::UnreadOf(q);
      auto [it, _] = files.schemas.insert_or_assign(
          std::move(key),
          StatementFileCache::Inspected{q.schema(), std::move(unread), StatementFileCache::Inspected::Status::Ok});
      return detail::QueryAccess::WithUnread(
          st.session.FromTable(Table::FromBatches(it->second.schema, {})), it->second.unread);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::Cancelled) {
        files.schemas.try_emplace(
            std::move(key),
            StatementFileCache::Inspected{{}, {}, StatementFileCache::Inspected::Status::FailedNoFallback});
      }
      throw;
    }
  }
  Query q = hooks.scan(st.session, paths, options);
  auto scan = detail::QueryAccess::Data(q).input->scan;
  const Schema& actual_schema = scan ? scan->schema() : q.schema();
  auto actual_unread = scan ? scan->unread() : detail::QueryAccess::UnreadOf(q);
  if (auto it = files.schemas.find(key); it != files.schemas.end()) {
    using Status = StatementFileCache::Inspected::Status;
    if (it->second.status == Status::FailedNoFallback || it->second.status == Status::FailedConflict ||
        it->second.schema != actual_schema || !SameUnreadColumns(it->second.unread, actual_unread)) {
      throw EngineError(ErrorCode::IO,
                        "registered " + format + " file schema changed during statement planning");
    }
  } else {
    files.schemas.emplace(
        key, StatementFileCache::Inspected{actual_schema, actual_unread, StatementFileCache::Inspected::Status::Ok});
  }
  if (scan) files.scans[std::move(key)] = scan;
  return scan ? detail::QueryAccess::WithUnread(q, std::move(actual_unread)) : q;
}

// Thrown only while the types of parameters are found, when an argument of a table function has no
// value yet. The type that the function expects is recorded before.
struct UnboundTableParam {};

// The arguments of read_<format>(...) without a name. Those with one come after them.
std::span<const ExprAst> PathArguments(const TableRefAst& ref) {
  const auto named = std::ranges::find_if(ref.arg_names, [](const auto& name) { return !name.text.empty(); });
  return std::span(ref.func_args).first(ref.arg_names.empty() ? ref.func_args.size() : named - ref.arg_names.begin());
}

detail::FileScanOptions OptionsOf(const TableRefAst& ref) {
  detail::FileScanOptions options;
  for (size_t i = PathArguments(ref).size(), first = i; i < ref.func_args.size(); ++i) {
    const auto& [name, pos] = ref.arg_names[i];
    const auto option = detail::FoldAscii(name);
    if (option != "binary_as_string" && option != "filename" && option != "hive_partitioning" && option != "union_by_name")
      Fail(pos, "read_parquet has no option '" + name + "', only: binary_as_string, filename, hive_partitioning, union_by_name");
    for (size_t before = first; before < i; ++before)
      if (detail::FoldAscii(ref.arg_names[before].text) == option) Fail(pos, "read_parquet gets '" + option + "' twice");
    const auto& value = ref.func_args[i];
    if (option == "filename") {
      if (value.kind == ExprKind::Boolean) {
        if (value.flag) options.filename_column = option;
      } else if (value.kind == ExprKind::String && !value.text.empty()) {
        options.filename_column = value.text;
      } else {
        Fail(value.pos, "filename is TRUE, FALSE or the name of the column in quotes");
      }
      continue;
    }
    if (value.kind != ExprKind::Boolean) Fail(value.pos, option + " is TRUE or FALSE");
    (option == "union_by_name" ? options.union_by_name : option == "hive_partitioning" ? options.hive_partitioning : options.binary_as_string) = value.flag;
  }
  return options;
}

std::vector<std::string> ExtractFilePaths(PlannerState& st, const TableRefAst& ref, std::string_view format) {
  const std::string fn = "read_" + std::string(format);
  std::vector<std::string> raw;
  if (PathArguments(ref).size() != 1) Fail(ref.pos, fn + " requires 1 path or list of paths argument");
  bool unbound = false;
  auto extract_one = [&](const ExprAst& elem, const std::string& err_msg) {
    if (elem.kind == ExprKind::String) {
      raw.push_back(elem.text);
      return;
    }
    if (elem.kind == ExprKind::Param) {
      const size_t idx = static_cast<size_t>(elem.param_index - 1);
      if (st.inferred_params && st.params.empty()) {
        RecordParamTypeIndices(st, {idx}, Type::Utf8);
        if (st.known_params && idx < st.known_params->size() && (*st.known_params)[idx]) {
          const auto& p = *(*st.known_params)[idx];
          if (p.is_null) {
            unbound = true;
            return;
          }
          if (!p.type.is_text()) Fail(elem.pos, fn + " path parameter must be a string", ErrorCode::Type);
          raw.push_back(p.text_val);
          return;
        }
        unbound = true;
        return;
      }
      if (idx >= st.params.size()) {
        Fail(elem.pos, "unbound SQL parameter $" + std::to_string(elem.param_index));
      }
      const auto& p = st.params[idx];
      if (p.is_null) Fail(elem.pos, fn + " path parameter cannot be NULL");
      if (!p.type.is_text()) Fail(elem.pos, fn + " path parameter must be a string", ErrorCode::Type);
      raw.push_back(p.text_val);
      return;
    }
    Fail(elem.pos, err_msg);
  };

  const auto& arg = ref.func_args[0];
  if (arg.kind == ExprKind::Call && arg.text == "__list_literal") {
    for (const auto& elem : arg.args) {
      extract_one(elem, fn + " path list entries must be string literals or parameters");
    }
  } else {
    extract_one(arg, fn + " requires a string literal, parameter, or list of them");
  }
  if (unbound) throw UnboundTableParam{};
  std::vector<std::string> expanded;
  for (const auto& p : raw) {
    auto& files = st.statement.files->lists[{std::string(format), p}];
    if (files.empty()) files = detail::CatalogAccess::ExpandFilePath(p, format, [&] { st.statement.Check(); });
    expanded.insert(expanded.end(), files.begin(), files.end());
  }
  if (expanded.empty()) Fail(ref.pos, fn + " matched no files");
  return expanded;
}

bool IsLiteralOf(const Expr& expr, const Type& type) {
  const auto& node = detail::ExprAccess::Get(expr);
  return (node.op == detail::Op::Literal || node.op == detail::Op::TypedNull) && node.type == type;
}

Relation PlanValues(PlannerState& st, const std::vector<std::vector<ExprAst>>& rows, Position pos, const std::vector<Type>* column_types) {
  if (rows.empty()) Fail(pos, "VALUES requires at least one row");
  const size_t ncols = rows[0].size();
  if (ncols == 0) Fail(pos, "VALUES row cannot be empty");
  for (const auto& r : rows) {
    if (r.size() != ncols) Fail(pos, "all VALUES rows must have the same number of columns");
  }
  Table dummy = MakeDummyOneRowTable();
  Query one_row = st.session.FromTable(dummy);
  std::vector<ColumnRef> empty_cols;
  for (const auto& r : rows) {
    for (const auto& value : r) RefuseHostCalls(st, value, "VALUES");
  }

  std::vector<std::vector<BoundVal>> bound_rows;
  bound_rows.reserve(rows.size());
  std::vector<std::optional<Type>> unified(ncols);
  const bool given = column_types && column_types->size() == ncols;
  for (const auto& r : rows) {
    std::vector<BoundVal> br;
    br.reserve(ncols);
    for (size_t c = 0; c < ncols; ++c) {
      if (given) {
        const Type& target = (*column_types)[c];
        auto bv = BindExpr(st, r[c], empty_cols, nullptr, nullptr, target);
        Expr cast = CastTo(st, std::move(bv), target, r[c].pos, false).expr;
        unified[c] = target;
        br.push_back({std::move(cast), target, false, nullptr});
        continue;
      }
      br.push_back(BindExpr(st, r[c], empty_cols));
    }
    bound_rows.push_back(std::move(br));
  }
  std::vector<std::shared_ptr<const Untyped>> open_parts(ncols);
  for (size_t c = 0; !given && c < ncols; ++c) {
    std::vector<std::pair<const BoundVal*, Position>> values;
    for (size_t r = 0; r < rows.size(); ++r) values.emplace_back(&bound_rows[r][c], rows[r][c].pos);
    const auto nested = [](const auto& v) { return !v.first->is_untyped_null && v.first->type.is_nested(); };
    if (std::ranges::any_of(values, nested)) {
      unified[c] = CommonResultType(values, &open_parts[c]);
      continue;
    }
    for (const auto& [v, vpos] : values)
      if (!v->is_untyped_null && !IsQuotedStringLiteral(*v)) unified[c] = unified[c] ? CommonSqlType(*unified[c], v->type, vpos) : v->type;
    for (const auto& [v, vpos] : values)
      if (IsQuotedStringLiteral(*v)) unified[c] = WithQuotedLiteral(unified[c], *v, vpos);
  }

  std::vector<std::string> phys_names;
  phys_names.reserve(ncols);
  std::vector<ColumnRef> out_cols;
  out_cols.reserve(ncols);
  for (size_t c = 0; c < ncols; ++c) {
    const std::string name = "col" + std::to_string(c + 1);
    std::string phys = st.FreshCol("__c");
    phys_names.push_back(phys);
    std::vector<size_t> col_untyped_params;
    if (!unified[c] && st.inferred_params && st.params.empty()) {
      for (size_t r = 0; r < bound_rows.size(); ++r) {
        CollectUntypedParams(bound_rows[r][c], col_untyped_params);
      }
      if (col_untyped_params.size() > 1) st.types_depend = true;
    }
    const Type fallback =
        (!col_untyped_params.empty() && st.inferred_params && st.params.empty()) ? st.placeholder_type : Type::Int32;
    const Type t = unified[c].value_or(fallback);
    // A column of only bare NULLs takes its type from the other arm of a set operation.
    const bool whole = !given && std::ranges::all_of(bound_rows, [&](const auto& row) { return row[c].whole; });
    out_cols.push_back({"", "", name, name, phys, t, true, false, !unified[c], whole, std::move(col_untyped_params)});
    out_cols.back().plain_null = !unified[c] && std::ranges::all_of(bound_rows, [&](const auto& row) { return IsPureUntypedNullExpr(row[c].expr); });
    out_cols.back().untyped_parts = std::move(open_parts[c]);
  }

  // Rows of literals that follow each other become one table. Every other row is a branch of a union, and the
  // scheduler looks through all branches for each step.
  std::vector<Query> parts;
  const auto add_row = [&](std::vector<Expr> row) {
    for (size_t c = 0; c < ncols; ++c) row[c] = row[c].Alias(phys_names[c]);
    parts.push_back(one_row.Select(std::move(row)));
  };
  const auto memory_limit = detail::RuntimeAccess::MemoryLimit(detail::RuntimeAccess::Bind(st.session), {});
  std::vector<std::vector<Expr>> literals, written;  // `written` has the same rows, with lists and the like as expressions
  const auto add_literals = [&] {
    const auto run = std::exchange(literals, {}), as_written = std::exchange(written, {});
    if (run.size() > 1) {
      Schema schema;
      for (size_t c = 0; c < ncols; ++c) schema.fields.push_back({phys_names[c], out_cols[c].type, false, {}});
      try {
        parts.push_back(st.session.FromTable(TableOfLiterals(std::move(schema), run, memory_limit)));
        return;
      } catch (const EngineError& error) {
        // A query that reads one row after the other can do with less memory than all of them take.
        if (error.code() != ErrorCode::ResourceLimit) throw;
      }
    }
    std::ranges::for_each(as_written.empty() ? run : as_written, add_row);
  };
  const auto nested = [&](size_t c) { return out_cols[c].type.is_nested(); };
  const bool any_nested = std::ranges::any_of(std::views::iota(size_t{0}, ncols), nested);
  for (size_t r = 0; r < bound_rows.size(); ++r) {
    std::vector<Expr> row;
    row.reserve(ncols);
    std::vector<BoundVal> lists;  // and other nested values, which are folded only if all others are literals
    bool literal = bound_rows.size() > 1 || !any_nested;
    for (size_t c = 0; c < ncols; ++c) {
      auto value = unified[c] ? CoerceTo(st, std::move(bound_rows[r][c]), out_cols[c].type, rows[r][c].pos, out_cols[c].untyped_parts)
                              : DefaultUntypedNull(st, std::move(bound_rows[r][c]), Type::Int32);
      if (any_nested && literal && nested(c)) lists.push_back(value);
      row.push_back(FoldConstantVal(st, std::move(value)).expr);
      literal = literal && (IsLiteralOf(row.back(), out_cols[c].type) || nested(c));
    }
    auto constants = literal && any_nested ? row : std::vector<Expr>{};
    for (size_t c = 0, at = 0; literal && c < ncols; ++c) {
      if (!nested(c)) continue;
      const auto constant = FoldNestedVal(st, lists[at++]);
      if (constant) constants[c] = *constant;
      literal = constant && IsLiteralOf(*constant, out_cols[c].type);
    }
    if (literal && any_nested) {
      literals.push_back(std::move(constants));
      written.push_back(std::move(row));
    } else if (literal) {
      literals.push_back(std::move(row));
    } else {
      add_literals();
      add_row(std::move(row));
    }
  }
  add_literals();
  return {detail::UnionAllInOrder(parts), std::move(out_cols)};
}

// The declared primary key of a table, as a dependency over this reference's columns. `cols` are those of `table`
// in its order. A file can have others than when it was registered, or the same ones in another order. So the key goes
// by name, and as when it was declared, each of its columns has to be there. A query that needs none of them can go on
// if one cannot be read now.
std::vector<KeyDependency> DeclaredKeys(const detail::StoredCatalogObject& obj, const Schema& table, const std::vector<ColumnRef>& cols,
                                        const detail::UnreadColumns* unread) {
  if (obj.primary_key.empty()) return {};
  if (unread)
    for (const auto& name : obj.primary_key)
      if (std::ranges::any_of(*unread, [&](const auto& column) { return detail::FoldAscii(column.name) == detail::FoldAscii(name); })) return {};
  std::vector<std::string> key;
  try {
    key = detail::ResolvePrimaryKey(obj.name, table, obj.primary_key);
  } catch (const EngineError& error) {
    throw EngineError(error.code(), std::string(error.what()) + ". The file has changed since it was registered with this key; register it again");
  }
  const auto& fields = table.fields;
  if (fields.size() != cols.size()) return {};  // Some cannot be read.
  KeyDependency dependency;
  for (const auto& name : key)
    dependency.key.push_back(cols[static_cast<size_t>(std::ranges::find(fields, name, &Field::name) - fields.begin())].physical);
  for (const auto& c : cols) dependency.determined.push_back(c.physical);
  return {std::move(dependency)};
}

Relation ExpandStoredObject(PlannerState& st, const detail::StoredCatalogObject& obj, bool is_temp,
                            std::string qualifier, const std::vector<std::string>* col_aliases, Position pos) {
  // A table, a registered query or a file: every read of it gives the same rows.
  auto read = [&](Query q) {
    std::vector<ColumnRef> cols;
    const Query table = q;
    const auto unread = detail::QueryAccess::UnreadOf(table);
    q = RenameToFresh(st, table, std::move(qualifier), cols, col_aliases);
    auto keys = DeclaredKeys(obj, table.schema(), cols, unread.get());
    Relation rel{q, std::move(cols), std::move(keys)};
    rel.source = std::make_shared<const SourceRead>(SourceRead{obj.version, std::move(q)});
    return rel;
  };
  if (const auto* t = std::get_if<detail::TableCatalogEntry>(&obj.payload))
    return read(detail::QueryAccess::WithUnread(
        t->scan ? detail::QueryAccess::Make(st.session, std::make_shared<detail::Input>(t->scan->plan))
                : st.session.FromTable(t->table),
        t->unread));
  if (const auto* r = std::get_if<detail::QueryCatalogEntry>(&obj.payload)) {
    ReadAs(r->query, obj.name);
    return read(r->query);
  }
  if (const auto* p = std::get_if<detail::FileCatalogEntry>(&obj.payload))
    return read(ScanFiles(st, FormatHooks(st, p->format, pos), p->format, p->paths));
  const auto& v = std::get<detail::ViewCatalogEntry>(obj.payload);
  const std::string view_key = detail::FoldAscii(obj.catalog) + "." + detail::FoldAscii(obj.schema) + "." +
                               detail::FoldAscii(obj.name);
  if (st.active_views.count(view_key)) Fail(pos, "cyclic view definition involving '" + obj.name + "'");
  if (st.expansion_depth >= kMaxExpansionDepth) Fail(pos, "view expansion depth limit exceeded");

  st.active_views.insert(view_key);
  ++st.expansion_depth;
  const bool prev_pv = st.in_persistent_view;
  const bool prev_temp = st.allow_temp_in_view;
  st.in_persistent_view = true;
  st.allow_temp_in_view = is_temp;

  // A stored view resolves names as it did when created: the caller's CTEs are not visible.
  auto outer_ctes = std::exchange(st.cte_stack, {});
  auto outer_scopes = std::exchange(st.outer_scopes, {});
  auto planned_ctes = std::exchange(st.planned_ctes, {});
  auto outer_reads = std::exchange(st.reads, {});  // the places in it are those of another text
  struct Guard {
    PlannerState& s;
    std::string k;
    bool pv, tv;
    decltype(PlannerState::cte_stack) ctes;
    decltype(PlannerState::planned_ctes) planned;
    decltype(PlannerState::outer_scopes) scopes;
    PlannerState::FailedReads reads;
    ~Guard() {
      s.active_views.erase(k);
      --s.expansion_depth;
      s.in_persistent_view = pv;
      s.allow_temp_in_view = tv;
      s.cte_stack = std::move(ctes);
      s.planned_ctes = std::move(planned);
      s.outer_scopes = std::move(scopes);
      s.reads = std::move(reads);
    }
  } guard{st, view_key, prev_pv, prev_temp, std::move(outer_ctes), std::move(planned_ctes), std::move(outer_scopes), std::move(outer_reads)};

  auto& parsed = st.parsed_views[{is_temp, detail::FoldAscii(obj.catalog), detail::FoldAscii(obj.schema),
                                  detail::FoldAscii(obj.name)}];
  if (!parsed) {
    auto view = ParseStatement(std::make_shared<const SqlText>(v.sql, obj.name), NamesOf(st.catalog.aggregates));
    st.statement.texts->Add(view.text);
    auto limited = WithLimits(st.statement, st.session, view, {});
    parsed = std::make_shared<const StatementAst>(std::move(limited ? *limited : view));
  }
  if (!std::holds_alternative<QueryAst>(parsed->body)) {
    Fail(pos, "view '" + obj.name + "' does not contain a query");
  }
  st.plan_work.AllowText(v.sql.size());  // for each use, because each is planned
  Relation inner = PlanQuery(st, std::get<QueryAst>(parsed->body));
  const auto names = NamesOfReference(v.column_aliases, col_aliases);
  std::vector<ColumnRef> cols;
  Query q = RenameToFresh(st, inner.query, std::move(qualifier), cols, &names);
  for (size_t i = 0; i < cols.size() && i < inner.columns.size(); ++i) {
    cols[i].untyped_null = inner.columns[i].untyped_null;
    cols[i].plain_null = inner.columns[i].plain_null;
    cols[i].untyped_parts = inner.columns[i].untyped_parts;
    cols[i].whole = inner.columns[i].whole;
  }
  return {std::move(q), std::move(cols)};
}

namespace {
// What the current thread is asking hosts for, the innermost first. A host may plan SQL to
// answer, and that SQL may ask it again.
struct ActiveLookup {
  const Session* session;
  const detail::HostName* name;
  const detail::TableFunctionArguments* arguments;
  const void* host;  // The function, or the catalog if it has a transaction. Any other catalog goes by its name.
  const ActiveLookup* outer;
};
thread_local const ActiveLookup* active_lookup = nullptr;

// Asks the host for a table by its case-folded name, once per statement and for each list of `arguments`. For a
// table of a catalog, that is its version. `answers` are those of the function or the catalog. See ActiveLookup for `host`.
// `shown` is the name for errors. An error of the host reaches the caller as it is, unless the statement was
// cancelled. To answer, the host may register another `function` by the same name and call that: this is no
// cycle.
template <class Ask>
const detail::StoredCatalogObject& AnswerOfHost(PlannerState& st, detail::HostTables& answers, const detail::HostName& name,
                                              const detail::TableFunctionArguments& arguments, const void* host, bool function,
                                              const std::string& shown, Position pos, const Ask& ask) {
  if (const auto known = answers.find(name); known != answers.end())
    for (const auto& answer : known->second)
      if (answer.arguments == arguments) return answer.table;
  for (auto* lookup = active_lookup; lookup; lookup = lookup->outer)
    if (lookup->session == &st.session && *lookup->name == name && lookup->host == host &&
        *lookup->arguments == arguments)
      Fail(pos, (function ? "cyclic call of table function: " : "cyclic catalog lookup: ") + shown);
  struct Scope {
    explicit Scope(const ActiveLookup& lookup) { active_lookup = &lookup; }
    ~Scope() { active_lookup = active_lookup->outer; }
  };
  const auto query = st.statement.active.AskHost([&](const BindContext& context) {
    const ActiveLookup lookup{&st.session, &name, &arguments, host, active_lookup};
    const Scope scope(lookup);
    auto answer = ask(context);
    // These count as errors of the host. So the planner does not try something else and asks again.
    if (!answer) Fail(pos, "unknown table or view: " + shown);
    if (!detail::QueryAccess::BelongsTo(st.session, *answer))
      Fail(pos, (function ? "the query from table function '" : "table '") + shown + "' does not belong to this session");
    return answer;
  });
  auto& of_name = answers[name];
  of_name.push_back({arguments, {name[0], name[1], shown, detail::QueryCatalogEntry{*query}}});
  return of_name.back().table;
}

// The catalog among those that the statement reads. Its BeginStatement() is called when it comes there.
detail::CatalogRead& ReadOf(PlannerState& st, const std::shared_ptr<Catalog>& catalog, const std::string& shown, Position pos) {
  detail::CheckStack();  // The host can run another statement to begin its catalog transaction.
  auto& catalogs = st.statement.reads->catalogs;
  if (const auto known = std::ranges::find(catalogs, catalog, &detail::CatalogRead::catalog); known != catalogs.end()) {
    // The host reads the catalog to begin with it.
    if (known->beginning) Fail(pos, "cyclic catalog lookup: " + shown);
    return *known;
  }
  const auto read = catalogs.insert(catalogs.end(), {catalog});
  detail::WithCleanup([&] {
    read->transaction = st.statement.active.AskHost([&](const BindContext& context) { return catalog->BeginStatement(context); });
  }, [&] { catalogs.erase(read); });
  read->beginning = false;
  return *read;
}

// The registered catalog of this name, or null. If the host plans this statement to find an answer for another one, it
// can have registered catalogs meanwhile. One that gives transactions stays the same for a statement that knew it and for
// all inside of it, because their tables are from one moment. For any other, the host's change counts at once.
std::shared_ptr<const detail::RegisteredCatalog> HostEntryOfName(PlannerState& st, std::string_view catalog_name,
                                                                 const std::string& shown, Position pos) {
  auto now = st.catalog.FindHostEntry(catalog_name);
  const auto now_cat = now ? now->catalog : nullptr;
  const auto& around = st.statement.reads->hosts;
  const auto known = [&](const auto& hosts) { return detail::FindHostEntry(hosts, catalog_name); };
  if (std::ranges::all_of(around, [&](const auto& hosts) {
        auto entry = known(hosts);
        return !entry || entry->catalog == now_cat;
      })) {
    return now;
  }
  for (const auto& hosts : around) {
    if (auto before = known(hosts); before && before->catalog && ReadOf(st, before->catalog, shown, pos).transaction) {
      return before;
    }
  }
  return now;
}

// Effective catalog entry for metadata listing (information_schema / SHOW TABLES).
// Reuses any already-opened transactional catalog from an enclosing statement as a replacement
// barrier, and only calls BeginStatement() on an earlier registration that opts into listing so
// untouched non-listing catalogs are never contacted.
std::shared_ptr<const detail::RegisteredCatalog> HostEntryForListing(
    PlannerState& st, std::string_view catalog_name, const std::string& shown, Position pos) {
  auto now = st.catalog.FindHostEntry(catalog_name);
  const auto now_cat = now ? now->catalog : nullptr;
  const auto& around = st.statement.reads->hosts;
  const auto known = [&](const auto& hosts) { return detail::FindHostEntry(hosts, catalog_name); };
  if (std::ranges::all_of(around, [&](const auto& hosts) {
        auto entry = known(hosts);
        return !entry || entry->catalog == now_cat;
      })) {
    return now;
  }
  const auto& opened = st.statement.reads->catalogs;
  for (const auto& hosts : around) {
    auto before = known(hosts);
    if (!before || !before->catalog) continue;
    if (const auto it = std::ranges::find(opened, before->catalog, &detail::CatalogRead::catalog);
        it != opened.end()) {
      if (it->beginning) Fail(pos, "cyclic catalog lookup: " + shown);
      if (it->transaction) return before;
      continue;
    }
    if (!before->catalog->SupportsListing()) continue;
    if (ReadOf(st, before->catalog, shown, pos).transaction) return before;
  }
  return now;
}

std::shared_ptr<Catalog> HostOfName(PlannerState& st, std::string_view catalog_name, const std::string& shown,
                                    Position pos) {
  auto entry = HostEntryOfName(st, catalog_name, shown, pos);
  return entry ? entry->catalog : nullptr;
}

std::shared_ptr<Catalog> HostOf(PlannerState& st, const TableRefAst& ref) {
  return HostOfName(st, ref.catalog, ref.catalog + "." + ref.schema + "." + ref.name, ref.pos);
}

void ForEachEffectiveHostCatalog(
    PlannerState& st, Position pos, const std::function<bool(std::string_view)>& matches_name,
    const std::function<bool(std::string_view, const std::shared_ptr<Catalog>&)>& visit) {
  const auto& around = st.statement.reads->hosts;
  if (around.size() <= 1) {
    if (!st.catalog.hosts) return;
    for (const auto& [_, entry] : *st.catalog.hosts) {
      if (!entry || !entry->catalog) continue;
      if (!matches_name(entry->name)) continue;
      if (!entry->catalog->SupportsListing()) continue;
      if (!visit(entry->name, entry->catalog)) break;
    }
    return;
  }
  std::map<std::string, std::shared_ptr<const detail::RegisteredCatalog>> candidates;
  if (st.catalog.hosts) {
    for (const auto& [folded, entry] : *st.catalog.hosts) {
      if (entry && entry->catalog) candidates.emplace(folded, entry);
    }
  }
  for (const auto& hosts : around) {
    if (!hosts) continue;
    for (const auto& [folded, entry] : *hosts) {
      if (entry && entry->catalog) candidates.emplace(folded, entry);
    }
  }
  for (const auto& [_, candidate] : candidates) {
    bool any_name_matches = false;
    for (const auto& hosts : around) {
      if (auto entry = detail::FindHostEntry(hosts, candidate->name); entry && matches_name(entry->name)) {
        any_name_matches = true;
        break;
      }
    }
    if (!any_name_matches) continue;
    auto effective = HostEntryForListing(st, candidate->name, candidate->name, pos);
    if (!effective || !effective->catalog) continue;
    if (!matches_name(effective->name)) continue;
    if (!effective->catalog->SupportsListing()) continue;
    if (!visit(effective->name, effective->catalog)) break;
  }
}

void WithHostListing(PlannerState& st, const std::shared_ptr<Catalog>& catalog, std::string_view display_name,
                     Position pos, const std::function<void(const BindContext&, CatalogTransaction*)>& fn) {
  detail::CheckStack();  // The host can run another statement while listing metadata.
  const std::string shown(display_name);
  auto& read = ReadOf(st, catalog, shown, pos);
  if (read.listing) Fail(pos, "cyclic catalog listing: " + shown);
  struct ListingGuard {
    bool& flag;
    explicit ListingGuard(bool& f) : flag(f) { flag = true; }
    ~ListingGuard() { flag = false; }
  };
  st.statement.active.AskHost([&](const BindContext& context) {
    const ListingGuard guard(read.listing);
    fn(context, read.transaction.get());
    return 0;
  });
}

const detail::StoredCatalogObject& LookUpHostTable(PlannerState& st, const TableRefAst& ref) {
  // Statements that are wrong in any case fail before the first call of the host.
  const auto unknown = [&] { Fail(ref.pos, "unknown catalog: " + ref.catalog); };
  if (st.catalog.only_listed ||
      std::ranges::none_of(st.statement.reads->hosts, [&](const auto& hosts) { return detail::FindHost(hosts, ref.catalog) != nullptr; }))
    unknown();
  if (!st.allow_temp_in_view)
    Fail(ref.pos, "persistent view cannot reference catalog: " + ref.catalog + "; use CREATE TEMP VIEW");
  const auto version = VersionOf(st, ref);
  const auto catalog = HostOf(st, ref);
  if (!catalog) unknown();
  auto shown = ref.catalog + "." + ref.schema + "." + ref.name;
  auto& read = ReadOf(st, catalog, shown, ref.pos);
  auto* const transaction = read.transaction.get();
  if (version && !transaction)
    Fail(ref.at.front().pos, "catalog '" + ref.catalog + "' has no versions of its tables", ErrorCode::NotImplemented);
  detail::TableFunctionArguments key;
  if (version) {
    key = {version->value()};  // Its type tells a number, a name and a time apart.
    shown += " at " + version->value().ToString();
  }
  // Without a transaction, a statement that the host plans to find an answer asks for its tables itself. It can run, and
  // a table that can be read only once would then be used up for the statement around it.
  auto& answers = transaction ? read.tables : st.statement.host_tables;
  const auto in = transaction ? std::string() : detail::FoldAscii(ref.catalog);
  return AnswerOfHost(st, answers, {in, detail::FoldAscii(ref.schema), detail::FoldAscii(ref.name)}, key, transaction ? catalog.get() : nullptr, false,
                      shown, ref.pos, [&](const BindContext& context) {
    const TableName name{ref.schema, ref.name};
    if (version) return transaction->ResolveTableAt(context, name, *version);
    return transaction ? transaction->ResolveTable(context, name) : catalog->ResolveTable(context, name);
  });
}

// The table that a call of a host's function in FROM stands for.
Relation CallTableFunction(PlannerState& st, const std::string& name, const TableFunction& function, const TableRefAst& ref) {
  if (!st.allow_temp_in_view)
    Fail(ref.pos, "persistent view cannot use table function '" + name + "'; use CREATE TEMP VIEW");
  const auto arguments = ArgumentsOfCall(st, name, function, ref);
  if (!arguments) {
    if (st.ends_at_unknown) throw UnboundTableParam{};
    Fail(ref.pos, "table function '" + name + "' needs a value for each parameter of the statement in its arguments");
  }
  const auto& table = AnswerOfHost(st, st.statement.host_tables, {"", "", detail::FoldAscii(name)}, *arguments, &function, true,
                                 name, ref.pos, [&](const BindContext& context) {
    return std::optional(detail::TableFunctionAccess::Bind(context, function, *arguments));
  });
  return ExpandStoredObject(st, table, true, ref.alias.empty() ? name : ref.alias,
                            ref.column_aliases.empty() ? nullptr : &ref.column_aliases, ref.pos);
}
}  // namespace

Relation ResolveNamedTable(PlannerState& st, const TableRefAst& ref) {
  const std::string disp_qual = ref.alias.empty() ? ref.name : ref.alias;
  const std::string folded_name = detail::FoldAscii(ref.name);
  const std::string folded_schema = detail::FoldAscii(ref.schema);
  const std::string folded_catalog = detail::FoldAscii(ref.catalog);
  const auto* aliases = ref.column_aliases.empty() ? nullptr : &ref.column_aliases;
  if (!ref.at.empty() && (folded_catalog.empty() || folded_catalog == detail::FoldAscii(st.catalog.main_catalog->default_catalog())))
    Fail(ref.at.front().pos, "only a table of a registered catalog has versions, and not '" + ref.name + "'");

  // 1. Unqualified name: check CTEs -> per-call tables -> session_queries -> temp -> database
  if (ref.schema.empty() && ref.catalog.empty()) {
    for (auto it = st.cte_stack.rbegin(); it != st.cte_stack.rend(); ++it) {
      for (const auto& cte : *it) {
        if (cte.folded_name == folded_name) {
          std::vector<ColumnRef> cols;
          const auto names = NamesOfReference(cte.output_names, aliases);
          Query q = RenameToFresh(st, cte.query, disp_qual, cols, &names);
          for (size_t i = 0; i < cols.size() && i < cte.untyped_nulls.size(); ++i) {
            cols[i].untyped_null = cte.untyped_nulls[i];
            cols[i].plain_null = cte.plain_nulls[i];
            cols[i].untyped_parts = cte.untyped_parts[i];
            cols[i].whole = cte.whole[i];
            if (i < cte.untyped_param_lists.size()) cols[i].untyped_params = cte.untyped_param_lists[i];
          }
          return {std::move(q), std::move(cols)};
        }
      }
    }
    if (!st.in_persistent_view) {
      const Query* per_call_hit = nullptr;
      size_t hits = 0;
      for (const auto& [k, q] : st.per_call_tables) {
        if (detail::FoldAscii(k) == folded_name) {
          per_call_hit = &q;
          ++hits;
        }
      }
      if (hits > 1) Fail(ref.pos, "ambiguous per-call table name: " + ref.name);
      if (hits == 1) {
        if (!detail::QueryAccess::BelongsTo(st.session, *per_call_hit)) {
          Fail(ref.pos, "table '" + ref.name + "' does not belong to this session");
        }
        std::vector<ColumnRef> cols;
        ReadAs(*per_call_hit, ref.name);
        Query q = RenameToFresh(st, *per_call_hit, disp_qual, cols, aliases);
        return {std::move(q), std::move(cols)};
      }
    }
    // Temporary objects (including registered queries) shadow main ones; plain queries
    // and TEMP views may read them, persistent views may not.
    auto temp_obj = st.catalog.FindTemp(ref.name);
    if (temp_obj && st.allow_temp_in_view) {
      return ExpandStoredObject(st, *temp_obj, true, disp_qual, aliases, ref.pos);
    }
    if (auto obj = st.catalog.FindMain("", ref.name)) {
      return ExpandStoredObject(st, *obj, false, disp_qual, aliases, ref.pos);
    }
    if (temp_obj) {
      Fail(ref.pos, "persistent view cannot reference temporary object: " + ref.name + "; use CREATE TEMP VIEW");
    }
    if (!st.in_persistent_view && st.table_resolver && *st.table_resolver) {
      if (auto resolved = st.statement.active.AskHost([&](const BindContext&) { return (*st.table_resolver)(ref.name); })) {
        if (!detail::QueryAccess::BelongsTo(st.session, *resolved)) {
          Fail(ref.pos, "table '" + ref.name + "' does not belong to this session");
        }
        std::vector<ColumnRef> cols;
        ReadAs(*resolved, ref.name);
        Query q = RenameToFresh(st, *resolved, disp_qual, cols, aliases);
        return {std::move(q), std::move(cols)};
      }
    }
    std::string hint;
    for (const auto* cte : st.planned_ctes) {
      if (detail::FoldAscii(cte->name) != folded_name) continue;
      hint = cte->recursive ? "; a recursive query can only read itself after its last UNION"
                            : "; a common table expression can only read itself after WITH RECURSIVE";
    }
    Fail(ref.pos, "unknown table or view: " + ref.name + hint);
  }

  // 2. Qualified schema.name or catalog.schema.name
  const auto& temp_catalog = *st.catalog.temp_catalog;
  const auto& main_catalog = *st.catalog.main_catalog;
  if (folded_schema == "temp" && (folded_catalog.empty() || folded_catalog == detail::FoldAscii(temp_catalog.default_catalog()))) {
    if (!st.allow_temp_in_view) Fail(ref.pos, "persistent view cannot reference temporary object: " + ref.name);
    if (auto obj = st.catalog.FindTemp(ref.name)) {
      return ExpandStoredObject(st, *obj, true, disp_qual, aliases, ref.pos);
    }
    Fail(ref.pos, "unknown temporary table or view: " + ref.name);
  }
  if (folded_schema == "information_schema" &&
      (folded_catalog.empty() || folded_catalog == detail::FoldAscii(main_catalog.default_catalog()))) {
    auto inspect_file = [&](const std::string& format, const std::vector<std::string>& paths,
                            const InspectedFileMetadata* fallback) -> std::optional<InspectedFileMetadata> {
      auto key = std::tuple{format, paths, detail::FileScanOptions{}};
      auto& files = *st.statement.files;
      if (auto it = files.scans.find(key); it != files.scans.end() && it->second) {
        return InspectedFileMetadata{it->second->schema(), it->second->unread()};
      }
      if (auto it = files.schemas.find(key); it != files.schemas.end()) {
        using Status = StatementFileCache::Inspected::Status;
        if (it->second.status != Status::Ok) {
          if (fallback) {
            if (it->second.status == Status::FailedNoFallback) {
              it->second.schema = fallback->schema;
              it->second.unread = fallback->unread;
              it->second.status = Status::FailedFallback;
            } else if (it->second.status == Status::FailedFallback &&
                       (it->second.schema != fallback->schema ||
                        !SameUnreadColumns(it->second.unread, fallback->unread))) {
              it->second.status = Status::FailedConflict;
            }
          }
          return std::nullopt;
        }
        return InspectedFileMetadata{it->second.schema, it->second.unread};
      }
      auto hooks = detail::CatalogAccess::Get(st.session)->GetFormatHooks(format);
      if (!hooks.scan) return std::nullopt;
      try {
        Query q = hooks.scan(st.session, paths, {});
        auto scan = detail::QueryAccess::Data(q).input->scan;
        auto unread = scan ? scan->unread() : detail::QueryAccess::UnreadOf(q);
        InspectedFileMetadata out{q.schema(), std::move(unread)};
        files.schemas.insert_or_assign(
            std::move(key),
            StatementFileCache::Inspected{out.schema, out.unread, StatementFileCache::Inspected::Status::Ok});
        return out;
      } catch (const EngineError& error) {
        if (error.code() == ErrorCode::Cancelled) throw;
        using Status = StatementFileCache::Inspected::Status;
        if (fallback) {
          files.schemas.insert_or_assign(
              std::move(key), StatementFileCache::Inspected{fallback->schema, fallback->unread, Status::FailedFallback});
        } else {
          files.schemas.insert_or_assign(std::move(key),
                                         StatementFileCache::Inspected{{}, {}, Status::FailedNoFallback});
        }
        return std::nullopt;
      }
    };
    auto resolve_view = [&](detail::CatalogSnapshot listed_snapshot,
                            const detail::StoredCatalogObject& obj, bool is_temp) -> Schema {
      return SchemaOfObject(st.session, st.statement.active, listed_snapshot, obj, is_temp,
                            st.statement.files, /*metadata_only=*/true);
    };
    InformationSchemaHint hint;
    if (auto it = st.info_schema_hints.find(&ref); it != st.info_schema_hints.end()) {
      hint = it->second;
    }
    HostCatalogLister host_lister;
    if (!st.inferring_types && !st.catalog.only_listed && st.allow_temp_in_view) {
      host_lister.for_each_catalog =
          [&](const std::function<bool(std::string_view)>& matches_name,
              const std::function<bool(std::string_view, const std::shared_ptr<Catalog>&)>& visit) {
            ForEachEffectiveHostCatalog(st, ref.pos, matches_name, visit);
          };
      host_lister.with_catalog = [&](const std::shared_ptr<Catalog>& catalog, std::string_view display_name,
                                     const std::function<void(const BindContext&, CatalogTransaction*)>& fn) {
        WithHostListing(st, catalog, display_name, ref.pos, fn);
      };
    }
    if (auto table = BuildInformationSchemaTable(st.session, st.statement.active, st.catalog, folded_name,
                                                 st.allow_temp_in_view, inspect_file, resolve_view, hint,
                                                 host_lister)) {
      std::vector<ColumnRef> cols;
      Query q = RenameToFresh(st, st.session.FromTable(std::move(*table)), disp_qual, cols, aliases);
      return {std::move(q), std::move(cols)};
    }
    Fail(ref.pos, "unknown table or view: " + ref.schema + "." + ref.name);
  }
  if (!folded_catalog.empty() && folded_catalog != detail::FoldAscii(main_catalog.default_catalog())) {
    return ExpandStoredObject(st, LookUpHostTable(st, ref), true, disp_qual, aliases, ref.pos);
  }
  if (auto obj = st.catalog.FindMain(ref.schema, ref.name)) {
    return ExpandStoredObject(st, *obj, false, disp_qual, aliases, ref.pos);
  }
  Fail(ref.pos, "unknown table or view: " + ref.schema + "." + ref.name);
}

// ============================================================================
// Join Tree Planning (Inner/Comma Reordering + Common-OR-Key Extraction + Outer Boundaries)
// ============================================================================

// True when `ref` is a single table or an inner/comma join. Its inner-join region is
// planned together; outer-join subtrees inside it become leaves until OpenOuterJoins
// finds that WHERE makes one of them an inner join.
bool IsContiguousInnerJoinTree(const TableRefAst& ref) {
  if (ref.kind != TableRefKind::Join) return true;
  return (ref.join_type == JoinType::Inner || ref.join_type == JoinType::Cross) && ref.using_cols.empty() &&
         !ref.natural && !ref.asof && !IsLateralJoin(ref);
}

Relation PlanSingleTableRef(PlannerState& st, const TableRefAst& ref);

// `starts` is for SettleOnNames.
void CollectInnerRegion(PlannerState& st, const TableRefAst& ref,
                        std::vector<Relation>& leaves,
                        std::vector<ExprAst>& inner_preds, const std::vector<size_t>& starts = {0}) {
  if (ref.kind == TableRefKind::Join && IsContiguousInnerJoinTree(ref)) {
    CollectInnerRegion(st, *ref.left, leaves, inner_preds, starts);
    std::vector<ColumnRef> before;
    if (HasLateral(*ref.right)) {
      for (const auto& leaf : leaves) before.insert(before.end(), leaf.columns.begin(), leaf.columns.end());
    }
    {
      const OuterScope scope(st, before, ref.comma_join
                                             ? "from a table before the comma; write CROSS JOIN instead of the comma"
                                             : "from a table outside the parentheses around it");
      auto right_starts = starts;
      right_starts.push_back(leaves.size());
      CollectInnerRegion(st, *ref.right, leaves, inner_preds, right_starts);
    }
    if (ref.on) {
      std::vector<const ExprAst*> cs;
      SplitConjuncts(*ref.on, cs);
      for (const ExprAst* c : cs) {
        inner_preds.push_back(*c);
        SettleOnNames(st, inner_preds.back(), leaves, starts);
      }
    }
    return;
  }
  leaves.push_back(PlanSingleTableRef(st, ref));
}

}  // namespace

std::optional<Relation> FindNamedTable(PlannerState& st, const std::string& name, Position pos) {
  const bool given = std::ranges::any_of(st.per_call_tables, [&](const auto& table) { return detail::FoldAscii(table.first) == detail::FoldAscii(name); });
  if (!given && !st.catalog.FindTemp(name) && !st.catalog.FindMain("", name)) return {};
  return ResolveNamedTable(st, {.pos = pos, .name = name});
}

// Determine which leaf indices (0..leaves.size()-1) an expression references.
void CollectLeafDeps(const ExprAst& ast, const std::vector<Relation>& leaves, std::set<size_t>& deps) {
  if (ast.kind == ExprKind::Column) {
    if (!ast.physical.empty()) {
      for (size_t i = 0; i < leaves.size(); ++i) {
        for (const auto& c : leaves[i].columns) {
          if (c.physical == ast.physical) { deps.insert(i); return; }
        }
      }
      return;
    }
    // Count a leaf with any match, including an ambiguous one, so a multi-leaf predicate
    // is bound against the combined scope and reports the ambiguity.
    const auto fq = detail::FoldAscii(ast.qualifier);
    const auto fn = detail::FoldAscii(ast.text);
    bool matched = false;
    for (size_t i = 0; i < leaves.size(); ++i) {
      for (const auto& c : leaves[i].columns) {
        if (c.folded_name == fn && (fq.empty() || c.folded_qualifier == fq)) {
          deps.insert(i);
          matched = true;
          break;
        }
      }
    }
    // Mirror BindExpr's struct-field fallback (struct_col.field) when no table-qualified column matched.
    // A column of that name without fields counts as well: with one that has them it is ambiguous.
    // A plain name can mean a table, which is refused where that table is.
    if (!matched) {
      for (size_t i = 0; i < leaves.size(); ++i) {
        for (const auto& c : leaves[i].columns) {
          if (fq.empty() ? c.folded_qualifier == fn : c.folded_name == fq) {
            deps.insert(i);
            break;
          }
        }
      }
    }
    return;
  }
  if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists ||
      ast.kind == ExprKind::InSubquery || ast.kind == ExprKind::QuantifiedSubquery) {
    return;
  }
  for (const auto& a : ast.args) CollectLeafDeps(a, leaves, deps);
  if (ast.filter) CollectLeafDeps(*ast.filter, leaves, deps);
}

// Extract equality predicates common to EVERY arm of a top-level OR disjunction (e.g. TPC-H Q19).
void SplitDisjuncts(const ExprAst& ast, std::vector<const ExprAst*>& out) {
  if (ast.kind == ExprKind::Binary && ast.text == "or" && ast.args.size() == 2) {
    SplitDisjuncts(ast.args[0], out);
    SplitDisjuncts(ast.args[1], out);
    return;
  }
  out.push_back(&ast);
}

// Helper: execute a join between `left` and `right` given extracted equality pairs and optional residual filter.
Relation ExecuteInnerJoinPair(PlannerState& st, Relation left, Relation right,
                              const std::vector<std::pair<ExprAst, ExprAst>>& eqs,
                              const std::vector<ExprAst>& residuals) {
  // The inputs as they came, in case this join turns out to look one up by a key of the other.
  std::optional<std::pair<Relation, Relation>> inputs;
  if (residuals.empty() && !eqs.empty() && (!left.keys.empty() || !right.keys.empty())) inputs.emplace(left, right);
  std::vector<std::string> left_keys, right_keys;
  // A key that is a column of its input joins under its own name. Any other key is
  // computed into a column that the join's output drops again.
  std::vector<Expr> left_computed, right_computed;
  auto add_key = [&](Expr key, const Relation& side, std::vector<std::string>& keys, std::vector<Expr>& computed) {
    const auto& node = detail::ExprAccess::Get(key);
    if (node.op == detail::Op::Column && std::ranges::find(keys, node.name) == keys.end() &&
        std::ranges::find(side.columns, node.name, &ColumnRef::physical) != side.columns.end()) {
      keys.push_back(node.name);
      return;
    }
    keys.push_back(st.FreshCol("__jk"));
    computed.push_back(std::move(key).Alias(keys.back()));
  };
  for (const auto& [la, ra] : eqs) {
    auto lb = BindExpr(st, la, left.columns);
    auto rb = BindExpr(st, ra, right.columns);
    auto [lu, ru] = UnifyPair(st, std::move(lb), std::move(rb), la.pos);
    auto [lk, rk] = LookUpKeys(left.columns, std::move(lu.expr), right.columns, std::move(ru.expr));
    add_key(std::move(lk), left, left_keys, left_computed);
    add_key(std::move(rk), right, right_keys, right_computed);
  }
  // Leave an input that already has exactly its columns as it is. A projection between
  // two joins, even one that changes nothing but a name, is a pipeline stage of its own.
  auto project = [](Relation& side, const std::vector<Expr>& computed) {
    if (computed.empty() && std::ranges::equal(side.query.schema().fields, side.columns, {}, &Field::name,
                                               &ColumnRef::physical)) return;
    std::vector<Expr> columns;
    for (const auto& c : side.columns) columns.push_back(Col(c.physical));
    columns.insert(columns.end(), computed.begin(), computed.end());
    side.query = side.query.Select(std::move(columns));
  };
  if (!eqs.empty()) {
    project(left, left_computed);
    project(right, right_computed);
  }

  std::vector<ColumnRef> combined = left.columns;
  combined.insert(combined.end(), right.columns.begin(), right.columns.end());

  std::vector<Expr> res_terms;
  for (const auto& r : residuals) {
    auto rb = CoerceTo(st, BindExpr(st, r, combined, nullptr, nullptr, Type::Boolean), Type::Boolean, r.pos);
    res_terms.push_back(std::move(rb.expr));
  }
  std::optional<Expr> res_expr;
  if (!res_terms.empty()) res_expr = FoldBalanced(std::move(res_terms), &Expr::And);

  Query joined = left_keys.empty()
                     ? left.query.Join(right.query, {}, {}, JoinType::Cross, res_expr)
                     : left.query.Join(right.query, left_keys, right_keys, JoinType::Inner, res_expr);

  // Drop the computed keys, so that the output has exactly the columns of `combined`.
  if (!left_computed.empty() || !right_computed.empty()) {
    std::vector<Expr> clean;
    clean.reserve(combined.size());
    for (const auto& c : combined) clean.push_back(Col(c.physical));
    joined = joined.Select(std::move(clean));
  }
  // The join makes the two columns of every plain column equality equal on every row.
  std::vector<std::pair<std::string, std::string>> joined_equal;
  for (const auto& [la, ra] : eqs) {
    if (la.kind != ExprKind::Column || ra.kind != ExprKind::Column) continue;
    const auto* a = PlainColumn(left.columns, la);
    const auto* b = PlainColumn(right.columns, ra);
    // Each column must tell exactly what the other holds. Columns of two types
    // are compared after a conversion, which can map several values to one, and
    // equal floating-point values can differ: 0.0 equals -0.0.
    if (a && b && a->type == b->type && !a->type.is_floating()) joined_equal.emplace_back(a->physical, b->physical);
  }
  // A side keeps one row per key only if each of its rows meets at most one row
  // of the other side: the join fixes every column of a key that side still has
  // one row for.
  auto met_once = [&](const Relation& side, bool is_right) {
    return std::ranges::any_of(side.keys, [&](const KeyDependency& dependency) {
      return dependency.unique && std::ranges::all_of(dependency.key, [&](const std::string& k) {
        return std::ranges::any_of(joined_equal, [&](const auto& pair) { return (is_right ? pair.second : pair.first) == k; });
      });
    });
  };
  const bool left_stays = met_once(right, true), right_stays = met_once(left, false);
  for (auto& dependency : left.keys) dependency.unique &= left_stays;
  for (auto& dependency : right.keys) dependency.unique &= right_stays;
  // Each side's declared keys still determine its columns in the joined rows.
  Relation out{std::move(joined), std::move(combined), std::move(left.keys), std::move(left.equal)};
  std::ranges::move(right.keys, std::back_inserter(out.keys));
  std::ranges::move(right.equal, std::back_inserter(out.equal));
  if (inputs && joined_equal.size() == eqs.size() && (left_stays || right_stays)) {
    // When each side has a key the join covers, either can be looked up; keep the left as the rows.
    auto on = joined_equal;
    if (!left_stays) {
      std::swap(inputs->first, inputs->second);
      for (auto& pair : on) std::swap(pair.first, pair.second);
    }
    out.key_join = std::make_shared<const KeyJoin>(
        KeyJoin{std::move(inputs->first), std::move(inputs->second), std::move(on), out.query});
  }
  std::ranges::move(joined_equal, std::back_inserter(out.equal));
  return out;
}

namespace {

bool SameEquality(const ExprAst& a, const ExprAst& b) {
  if (a.kind != ExprKind::Binary || a.text != "=" || a.args.size() != 2) return false;
  if (b.kind != ExprKind::Binary || b.text != "=" || b.args.size() != 2) return false;
  return (AstStructurallyEqual(a.args[0], b.args[0]) && AstStructurallyEqual(a.args[1], b.args[1])) ||
         (AstStructurallyEqual(a.args[0], b.args[1]) && AstStructurallyEqual(a.args[1], b.args[0]));
}

std::vector<ExprAst> ExtractCommonOrEqualities(const ExprAst& pred) {
  std::vector<const ExprAst*> arms;
  SplitDisjuncts(pred, arms);
  if (arms.size() < 2) return {};
  std::vector<const ExprAst*> first_conj;
  SplitConjuncts(*arms[0], first_conj);
  std::vector<ExprAst> common;
  for (const ExprAst* cand : first_conj) {
    if (cand->kind != ExprKind::Binary || cand->text != "=" || cand->args.size() != 2) continue;
    bool in_all = true;
    for (size_t i = 1; i < arms.size(); ++i) {
      std::vector<const ExprAst*> arm_conj;
      SplitConjuncts(*arms[i], arm_conj);
      bool found = false;
      for (const ExprAst* ac : arm_conj) {
        if (SameEquality(*cand, *ac)) { found = true; break; }
      }
      if (!found) { in_all = false; break; }
    }
    if (in_all) common.push_back(*cand);
  }
  return common;
}

Relation FilterRelation(PlannerState& st, Relation rel, std::vector<ExprAst> preds);

// Conditions for an outer join that is planned already. They can go below it, so it is planned again with them.
// That is done once for all of them, as it plans the joins below again too.
struct WaitingConditions {
  std::vector<ExprAst> on_it;
  std::vector<Expr> later;  // for PlaceConditions
};
std::vector<std::optional<WaitingConditions>> OpenOuterJoins(PlannerState& st, std::vector<Relation>& leaves,
                                                             std::vector<ExprAst>& preds);
Relation PlanWithConditions(PlannerState& st, const Relation& rel, WaitingConditions conditions);

Expr BindCondition(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& columns) {
  return CoerceTo(st, BindExpr(st, ast, columns, nullptr, nullptr, Type::Boolean), Type::Boolean, ast.pos).expr;
}

// Filters `rel` by conditions without subqueries. A semi join can have settled all of a written one, and then TRUE is left. A
// filter for that would copy each row.
void KeepRowsWhere(PlannerState& st, Relation& rel, const std::vector<ExprAst>& conditions) {
  std::vector<Expr> bound;
  for (const auto& p : conditions)
    if (p.kind != ExprKind::Boolean || !p.flag) bound.push_back(BindCondition(st, p, rel.columns));
  if (!bound.empty()) rel.query = detail::QueryAccess::Filter(rel.query, std::move(bound));
}

// Whether a query forms groups, or makes its rows distinct.
bool FormsGroups(const Query& query) {
  for (const auto* plan = &detail::QueryAccess::Data(query).StageShape(); plan; plan = plan->upstream.get())
    if (plan->aggregate || plan->distinct != detail::BoundPlan::Distinct::None) return true;
  return false;
}

// A condition on a column of one input also holds for every column that the joins make equal to it. Adds it to `further` for those that come out
// of groups: below them it drops rows before they are grouped. Otherwise it depends on the order of the joins whether the groups learn of it. A
// scan does not need it, as the join tells it which keys there are.
void PassConditionsToGroups(const std::vector<ExprAst>& conditions, const std::vector<MultiLeafPred>& joined, const std::vector<Relation>& leaves,
                            std::vector<std::vector<ExprAst>>& further) {
  std::vector<bool> groups;
  for (const auto& leaf : leaves) groups.push_back(FormsGroups(leaf.query));
  if (std::ranges::find(groups, true) == groups.end()) return;
  struct Column { size_t leaf; const ColumnRef* ref; };
  std::vector<std::pair<Column, Column>> equal;
  for (const auto& p : joined) {
    if (p.synthetic_key_only || p.ast.kind != ExprKind::Binary || p.ast.text != "=" || p.lhs_deps.size() != 1 || p.rhs_deps.size() != 1) continue;
    const size_t left = *p.lhs_deps.begin(), right = *p.rhs_deps.begin();
    const auto *a = PlainColumn(leaves[left].columns, p.ast.args[0]), *b = PlainColumn(leaves[right].columns, p.ast.args[1]);
    // As in ExecuteInnerJoinPair: other values can be equal without being the same. And a condition has to mean the same for both columns. A NULL
    // without a type only looks like an INTEGER, and `//` tells a declared DECIMAL from a whole number that needs as many digits.
    if (!a || !b || a->type != b->type || a->type.is_floating() || a->type.is_nested()) continue;
    if (a->untyped_null || b->untyped_null || IsWhole(a->type, a->whole) != IsWhole(b->type, b->whole)) continue;
    equal.push_back({{left, a}, {right, b}});
  }
  for (const auto& condition : conditions) {
    std::set<size_t> deps;
    if (ContainsSubquery(condition)) continue;
    CollectLeafDeps(condition, leaves, deps);
    if (deps.size() != 1) continue;
    const size_t leaf = *deps.begin();
    const ColumnRef* read = nullptr;
    bool one = true;
    ForEachColumn(condition, [&](const ExprAst& c) {
      const auto* column = PlainColumn(leaves[leaf].columns, c);
      one = one && column && (!read || read == column);
      read = column;
    });
    if (!one || !read) continue;
    std::vector<Column> same{{leaf, read}};
    for (size_t i = 0; i < same.size(); ++i)
      for (const auto& [a, b] : equal)
        for (const auto& [from, to] : {std::pair(a, b), std::pair(b, a)})
          if (from.ref == same[i].ref && std::ranges::find(same, to.ref, &Column::ref) == same.end()) same.push_back(to);
    for (const auto& [other, column] : std::span(same).subspan(1)) {
      if (!groups[other]) continue;
      auto passed = condition;
      ForEachColumn(passed, [&](ExprAst& c) {
        c.qualifier = column->qualifier;
        c.text = column->name;
        c.physical = column->physical;
      });
      const auto known = [&](const ExprAst& c) { return AstStructurallyEqual(c, passed, &leaves[other].columns); };
      if (std::ranges::none_of(conditions, known) && std::ranges::none_of(further[other], known)) further[other].push_back(std::move(passed));
    }
  }
}

// Plan a contiguous inner/comma join region with single-table pushdown, OR factor
// extraction, selective uncorrelated IN pushdown, and cost-based DPccp join ordering.
Relation PlanInnerRegion(PlannerState& st, std::vector<Relation> leaves,
                         std::vector<ExprAst> preds, std::vector<ExprAst>& leftover_preds) {
  if (leaves.size() == 1) {
    std::vector<ExprAst> own;
    for (auto& p : preds) (ContainsSubquery(p) ? leftover_preds : own).push_back(std::move(p));
    return FilterRelation(st, std::move(leaves[0]), std::move(own));
  }
  for (auto& p : preds) p.follows = false;  // Here they all count as written.
  auto waiting = OpenOuterJoins(st, leaves, preds);
  const auto plan_with_waiting = [&](size_t leaf) {
    if (auto conditions = std::exchange(waiting[leaf], std::nullopt))
      leaves[leaf] = PlanWithConditions(st, leaves[leaf], std::move(*conditions));
  };

  // Pass 1: push single-leaf predicates onto leaf scans; classify multi-leaf predicates.
  std::vector<MultiLeafPred> multi;
  std::vector<ExprAst> subquery_preds;
  auto add_multi = [&](ExprAst ast, std::set<size_t> deps, bool synthetic) {
    MultiLeafPred info{std::move(ast), std::move(deps), synthetic, false, {}, {}};
    if (info.ast.kind == ExprKind::Binary && info.ast.text == "=" && info.ast.args.size() == 2) {
      CollectLeafDeps(info.ast.args[0], leaves, info.lhs_deps);
      CollectLeafDeps(info.ast.args[1], leaves, info.rhs_deps);
    }
    multi.push_back(std::move(info));
  };
  std::vector<std::vector<Expr>> on_leaf(leaves.size());
  for (const auto& p : preds) {
    if (ContainsSubquery(p)) { subquery_preds.push_back(p); continue; }
    std::set<size_t> deps;
    CollectLeafDeps(p, leaves, deps);
    if (deps.size() <= 1) {
      // Constant predicate -> apply to leaf 0.
      const size_t idx = deps.empty() ? 0 : *deps.begin();
      plan_with_waiting(idx);
      on_leaf[idx].push_back(BindCondition(st, p, leaves[idx].columns));
      // If it is not true, none of the other tables has to be read either.
      const auto& bound = detail::ExprAccess::Get(on_leaf[idx].back());
      if (deps.empty() && (bound.op == detail::Op::TypedNull || (bound.op == detail::Op::Literal && !bound.value))) {
        for (size_t i = 1; i < leaves.size(); ++i) {
          plan_with_waiting(i);
          on_leaf[i].push_back(on_leaf[idx].back());
        }
      }
    } else {
      // Extract common equalities across OR arms as join-key candidates; defer per-leaf
      // OR factor pushdown until after checking all multi-leaf predicates for errors.
      if (p.kind == ExprKind::Binary && p.text == "or") {
        for (auto& eq : ExtractCommonOrEqualities(p)) {
          std::set<size_t> eq_deps;
          CollectLeafDeps(eq, leaves, eq_deps);
          if (eq_deps.size() >= 2) add_multi(std::move(eq), std::move(eq_deps), true);
        }
      }
      add_multi(p, std::move(deps), false);
    }
  }
  for (size_t i = 0; i < leaves.size(); ++i)
    if (!on_leaf[i].empty()) leaves[i].query = detail::QueryAccess::Filter(leaves[i].query, std::move(on_leaf[i]));
  JoinByKeysWithNulls(multi, leaves);

  // Check once whether any multi-leaf join predicate can throw (syntactically or via
  // implicit binding casts); if so, keep FROM-order joins and skip IN pushdown.
  const auto freedom = st.inferred_params ? JoinFreedom::None : FreedomOf(st, multi, subquery_preds, leaves);

  // Apply sound per-leaf OR factors only when the target leaf has no potentially throwing
  // computations that the new filter would run ahead of. It does not matter whether another part
  // of the OR can fail: the factors drop a row only if each arm is false for it without that part.
  if (freedom != JoinFreedom::None) {
    std::vector<std::vector<ExprAst>> factors(leaves.size()), further(leaves.size());
    if (freedom == JoinFreedom::All) PassConditionsToGroups(preds, multi, leaves, further);
    for (const auto& pi : multi) {
      if (pi.synthetic_key_only || pi.ast.kind != ExprKind::Binary || pi.ast.text != "or") continue;
      auto leaf_filters = ExtractOrLeafFilters(st, pi.ast, leaves);
      for (size_t i = 0; i < leaves.size(); ++i) std::ranges::move(leaf_filters[i].filters, std::back_inserter(further[i]));
    }
    for (size_t i = 0; i < leaves.size(); ++i) {
      for (auto& f : further[i]) {
        auto pb = CoerceTo(st, BindExpr(st, f, leaves[i].columns, nullptr, nullptr, Type::Boolean),
                           Type::Boolean, f.pos);
        if (!IsNonThrowingBound(leaves[i].columns, pb.expr)) continue;
        // It is tested on the pairs of the join again. On all rows of the table, a text for each row costs more
        // than the join if the filter keeps most of them.
        if (ComputesText(leaves[i].columns, pb.expr)) continue;
        f.follows = true;
        factors[i].push_back(std::move(f));
      }
    }
    for (size_t i = 0; i < leaves.size(); ++i) {
      // The conditions that wait cannot fail, so this holds with them as well.
      if (factors[i].empty() || !CanSafelyPushFilterOntoLeaf(leaves[i].query)) continue;
      if (waiting[i]) std::ranges::move(factors[i], std::back_inserter(waiting[i]->on_it));
      else leaves[i] = FilterRelation(st, std::move(leaves[i]), std::move(factors[i]));
    }
  }
  for (size_t i = 0; i < leaves.size(); ++i) plan_with_waiting(i);

  // Pass 2: push selective uncorrelated single-leaf positive IN subqueries onto their leaf
  // before join ordering so selective semi-joins shrink large tables before joining.
  // Stop pushing once any earlier subquery predicate is deferred, preserving written
  // subquery evaluation order so a later IN cannot hide errors from an earlier EXISTS/subquery.
  if (!subquery_preds.empty()) {
    std::vector<ColumnRef> all_leaf_cols;
    for (const auto& leaf : leaves) {
      all_leaf_cols.insert(all_leaf_cols.end(), leaf.columns.begin(), leaf.columns.end());
    }
    bool deferred_prior_subquery = false;
    for (const auto& p : subquery_preds) {
      const auto& outer_names = p.subquery && p.subquery->on_scope ? p.subquery->on_scope->join : all_leaf_cols;
      if (freedom == JoinFreedom::All && !deferred_prior_subquery &&
          p.kind == ExprKind::InSubquery && !p.flag && p.args.size() == 1 &&
          p.args[0].kind != ExprKind::Tuple && !ContainsSubquery(p.args[0])) {
        std::set<size_t> deps;
        CollectLeafDeps(p.args[0], leaves, deps);
        if (deps.size() == 1 && CanSafelyPushFilterOntoLeaf(leaves[*deps.begin()].query) &&
            !ReadsOuter(st, p.subquery, outer_names)) {
          const size_t idx = *deps.begin();
          const OuterScope scope(st, outer_names, *p.subquery);
          Relation inner = PlanQuery(st, *p.subquery);
          if (inner.columns.size() == 1 &&
              EstimateCardinality(inner.query) < EstimateCardinality(leaves[idx].query) &&
              TryApplyUncorrelatedPositiveIn(st, leaves[idx], p.args[0], inner, p.pos)) {
            continue;
          }
          // Reuse this already-planned uncorrelated subquery in DecorrelateInSubquery.
          st.cached_uncorr_in.emplace_back(p.subquery.get(), std::move(inner));
        }
      }
      deferred_prior_subquery = true;
      leftover_preds.push_back(p);
    }
  }

  // Pass 3: cost-based DPccp join ordering and tree materialization (keep original
  // connected FROM order during parameter inference or when a multi-leaf predicate can throw).
  return OrderAndExecuteInnerJoins(st, std::move(leaves), std::move(multi), leftover_preds,
                                   freedom != JoinFreedom::All);
}

// Restrict join rewrites to scans of plain columns with non-throwing
// filters. A registered query can itself contain limits or reductions.
const detail::BoundPlan* FilteredScan(const Query& query) {
  const auto& data = detail::QueryAccess::Data(query);
  const auto& plan = *data.Plan();
  if ((!data.input->table && !data.input->scan) || plan.upstream || plan.aggregate || plan.row_limit ||
      plan.ExtendsRows() || plan.single_row || !plan.order.empty() || plan.distinct != detail::BoundPlan::Distinct::None ||
      !std::ranges::all_of(plan.values, [](const auto& v) { return v->op == detail::Op::Column; }) ||
      !std::ranges::all_of(plan.predicates, [](const auto& p) { return detail::IsNonThrowingScanExpr(*p, detail::Overflow::MayHide); }))
    return nullptr;
  return &plan;
}

// The names a NATURAL JOIN of these inputs joins on, in the order of the left one.
std::vector<std::string> NaturalJoinColumns(const Relation& left, const Relation& right, Position pos) {
  std::vector<std::string> names;
  for (const auto& c : left.columns) {
    if (!c.hidden && !c.second_name && std::ranges::any_of(right.columns, [&](const ColumnRef& other) {
          return !other.hidden && !other.second_name && other.folded_name == c.folded_name;
        })) names.push_back(c.name);
  }
  if (names.empty()) Fail(pos, "the inputs of a NATURAL JOIN have no column name in common");
  return names;
}

// A distance between two values of `type`, if it is a constant whose length does not depend on where it begins.
FrameBound FixedDistance(const ExprAst& ast, const Type& type) {
  const bool counts = type.is_date() || type.integer_bits();
  if (ast.kind == ExprKind::Number && !ast.flag && counts) return FrameBound(Lit(ParseSqlInt64(ast.text, ast.pos)));
  // A time of day less an interval can be one before midnight.
  if (ast.kind != ExprKind::Interval || !ast.args.empty() || type.integer_bits() || type.is_time()) return std::nullopt;
  const auto unit = TryNormalizeIntervalUnit(ast.text);
  if (!unit || *unit == "month" || *unit == "quarter" || *unit == "year") return std::nullopt;
  // A day is not always as long where the clock changes.
  if (*unit == "day" || *unit == "week" ? type.id() == TypeId::Timestamp && !type.timezone().empty() : type.is_date()) return std::nullopt;
  const auto count = ParseSqlInt64(ast.extra, ast.pos);
  return count < 0 ? FrameBound() : FrameBound(count, *unit);
}

// Joins each left row with the nearest right one: of those with equal keys that lie on one side of its time. ON has the equalities, one comparison
// of a time of each table, and conditions on one table alone, which hold before the nearest row is chosen. The last column of USING is the time.
Relation PlanAsofJoin(PlannerState& st, JoinInputs source) {
  Relation left = source.inputs[0], right = source.inputs[1];
  const auto type = *source.type;
  const auto pos = source.pos;
  struct Pair { ExprAst left, right; std::string op; };  // left op right
  std::vector<Pair> keys, comparisons;
  std::vector<ExprAst> on_left, on_right, others;
  std::set<std::string> merged;  // the right columns of USING
  for (size_t i = 0; i < source.using_columns.size(); ++i) {
    const auto column = [&](const Relation& side) {
      const auto* c = ResolveColumn(side.columns, "", source.using_columns[i], pos);
      RequireReadable(*c, pos);
      ExprAst ast;
      ast.kind = ExprKind::Column;
      ast.pos = pos;
      ast.qualifier = c->qualifier;
      ast.text = c->name;
      ast.physical = c->physical;
      return ast;
    };
    Pair pair{column(left), column(right), "="};
    merged.insert(pair.right.physical);
    if (i + 1 == source.using_columns.size()) pair.op = ">=", comparisons.push_back(std::move(pair));
    else keys.push_back(std::move(pair));
  }
  const auto reads = [&](const ExprAst& ast) { return std::pair{ReferencesInner(ast, left.columns), ReferencesInner(ast, right.columns)}; };
  const auto compare = [&](const ExprAst& a, const std::string& op, const ExprAst& b) {
    static const std::map<std::string, std::string> turned{{"=", "="}, {"<", ">"}, {"<=", ">="}, {">", "<"}, {">=", "<="}};
    const auto found = turned.find(op);
    if (found == turned.end()) return false;
    const auto of_a = reads(a), of_b = reads(b);
    const std::pair only_left{true, false}, only_right{false, true};
    if (of_a == only_left && of_b == only_right) (op == "=" ? keys : comparisons).push_back({a, b, op});
    else if (of_a == only_right && of_b == only_left) (op == "=" ? keys : comparisons).push_back({b, a, found->second});
    else return false;
    return true;
  };
  const auto binary = [](const ExprAst& a, const std::string& op, const ExprAst& b) {
    auto out = Node(ExprKind::Binary, a.pos, op);
    out.args = {a, b};
    SetNesting(out);
    return out;
  };
  std::vector<ExprAst> on;
  for (const auto& c : source.on) {
    if (ContainsSubquery(c)) Fail(c.pos, "a subquery in the ON of an ASOF JOIN is not supported", ErrorCode::NotImplemented);
    if (c.kind != ExprKind::Between || c.flag || c.flag2) on.push_back(c);
    else on.push_back(binary(c.args[0], ">=", c.args[1])), on.push_back(binary(c.args[0], "<=", c.args[2]));
  }
  for (auto& c : on) {
    const auto [of_left, of_right] = reads(c);
    if (!of_right) on_left.push_back(std::move(c));
    else if (!of_left) on_right.push_back(std::move(c));
    else if (c.kind != ExprKind::Binary || c.args.size() != 2 || !compare(c.args[0], c.text, c.args[1])) others.push_back(std::move(c));
  }
  if (comparisons.empty()) Fail(pos, "an ASOF JOIN needs a comparison of a time of each table, such as a.ts >= b.ts");

  const auto same = [&](const ExprAst& a, const ExprAst& b, const Relation& side) {
    Schema schema;
    for (const auto& c : side.columns) schema.fields.push_back({c.physical, c.type, c.nullable, {}});
    const auto bound = detail::BindSelect(detail::BindInput(schema), {BindExpr(st, a, side.columns).expr.Alias("a"), BindExpr(st, b, side.columns).expr.Alias("b")});
    return detail::BoundExprEqual(bound.values[0], bound.values[1]);
  };
  const auto refuse = [&](const ExprAst& c) {
    Fail(c.pos, "besides equalities, conditions on one table and a comparison such as a.ts >= b.ts, an ASOF JOIN only takes how far away the row can be, such as b.ts >= a.ts - INTERVAL 5 MINUTE",
         ErrorCode::NotImplemented);
  };
  // Of two comparisons, that with a plain column of the left table says from where the nearest row is looked for, and the other one how far away it can be.
  const auto plain = [](const Pair& pair) { return pair.left.kind == ExprKind::Column; };
  if (comparisons.size() > 1 && !plain(comparisons[0])) std::swap(comparisons[0], comparisons[1]);
  const auto time = comparisons[0];
  const bool forward = time.op[0] == '<';
  // What says how far away the row can be, and the greatest distance if that is a constant.
  struct Limit { ExprAst condition; const ExprAst* distance; bool inclusive; };
  std::vector<Limit> limits;
  for (size_t i = 1; i < comparisons.size(); ++i) {
    const auto& [end, of_right, op] = comparisons[i];
    if (i > 1 || !plain(time) || plain(comparisons[i]) || (op[0] == '<') == forward || !same(of_right, time.right, right)) refuse(of_right);
    const bool counted = end.kind == ExprKind::Binary && end.text == (forward ? "+" : "-") && end.args.size() == 2 && same(end.args[0], time.left, left);
    limits.push_back({binary(end, op, of_right), counted ? &end.args[1] : nullptr, op.size() == 2});
  }
  // The distance itself: a.ts - b.ts < INTERVAL 5 MINUTE, or b.ts - a.ts if the next row is looked for.
  for (const auto& c : others) {
    if (c.kind != ExprKind::Binary || c.args.size() != 2 || (c.text != "<" && c.text != "<=" && c.text != ">" && c.text != ">=")) refuse(c);
    const auto &distance = c.args[c.text[0] == '<' ? 0 : 1], &limit = c.args[c.text[0] == '<' ? 1 : 0];
    const bool abs = distance.kind == ExprKind::Call && distance.text == "abs" && distance.args.size() == 1;
    const auto& difference = abs ? distance.args[0] : distance;
    if (reads(limit).second || difference.kind != ExprKind::Binary || difference.text != "-" || difference.args.size() != 2) refuse(c);
    const auto is = [&](size_t of_left, size_t of_right) {
      return reads(difference.args[of_left]) == std::pair{true, false} && reads(difference.args[of_right]) == std::pair{false, true} &&
             same(difference.args[of_left], time.left, left) && same(difference.args[of_right], time.right, right);
    };
    if (!(forward ? is(1, 0) || (abs && is(0, 1)) : is(0, 1) || (abs && is(1, 0)))) refuse(c);
    limits.push_back({c, &limit, c.text.size() == 2});
  }

  const auto add = [&](const ExprAst& a, const ExprAst& b) {
    return UnifyPair(st, BindExpr(st, a, left.columns), BindExpr(st, b, right.columns), a.pos);
  };
  std::vector<Expr> from_left, from_right;
  // The name of a column with this value: its own, or that of a new one.
  const auto name = [&](Expr value, std::vector<Expr>& more) {
    if (const auto& node = detail::ExprAccess::Get(value); node.op == detail::Op::Column) return node.name;
    auto fresh = st.FreshCol("__ak");
    more.push_back(std::move(value).Alias(fresh));
    return fresh;
  };
  std::vector<std::string> left_keys, right_keys;
  for (const auto& key : keys) {
    auto [l, r] = add(key.left, key.right);
    if (l.type.is_floating() || l.type.id() == TypeId::Decimal128 || l.type.is_nested())
      Fail(key.left.pos, "a key of an ASOF JOIN cannot be a " + l.type.ToString(), ErrorCode::NotImplemented);
    left_keys.push_back(name(std::move(l.expr), from_left));
    right_keys.push_back(name(std::move(r.expr), from_right));
  }
  auto [left_time, right_time] = add(time.left, time.right);
  if (!left_time.type.integer_bits() && !left_time.type.is_date() && left_time.type.id() != TypeId::Timestamp && !left_time.type.is_time())
    Fail(time.left.pos, "the comparison of an ASOF JOIN needs a date, a time or a whole number on both sides, and not a " + left_time.type.ToString() +
         (left_time.type.is_floating() || left_time.type.id() == TypeId::Decimal128 ? ". to_timestamp() makes a time of seconds since 1970, and a cast to BIGINT a whole number" : ""),
         ErrorCode::NotImplemented);
  auto moment = std::move(left_time.expr);
  // A left row that does not pass meets no row. It only stays where the join keeps such rows, and then a time that is missing does the same.
  const bool keeps = type == JoinType::Left || type == JoinType::LeftAnti;
  if (!on_left.empty() && keeps) {
    std::vector<Expr> terms;
    for (const auto& c : on_left) terms.push_back(BindCondition(st, c, left.columns));
    moment = IfElse(FoldBalanced(std::move(terms), &Expr::And), std::move(moment), LitNull(left_time.type));
  }
  const auto at = name(std::move(moment), from_left), found = name(std::move(right_time.expr), from_right);
  const auto prepare = [&](Relation& side, std::vector<Expr> more) {
    if (more.empty()) return;
    std::vector<Expr> columns;
    for (const auto& c : side.columns) columns.push_back(Col(c.physical));
    std::ranges::move(more, std::back_inserter(columns));
    side.query = side.query.Select(std::move(columns));
  };
  auto columns = left.columns;
  if (!on_left.empty() && !keeps) left = FilterRelation(st, std::move(left), on_left);
  if (!on_right.empty()) right = FilterRelation(st, std::move(right), on_right);
  prepare(left, std::move(from_left));
  prepare(right, std::move(from_right));
  AsofOptions options{.forward = forward, .strict = time.op.size() == 1};
  // Whether there is a row, and not too far away. Of those on one side of the time, the nearest one is the last to fail that.
  auto both = left.columns;
  both.insert(both.end(), right.columns.begin(), right.columns.end());
  std::vector<Expr> terms{Col(found).IsNotNull()};
  for (const auto& limit : limits) {
    if (!options.within.offset && limit.distance) options.within = FixedDistance(*limit.distance, left_time.type);
    if (!options.within.offset || !limit.inclusive || &limit != &limits.front()) terms.push_back(BindCondition(st, limit.condition, both));
  }
  auto joined = left.query.AsofJoin(right.query, left_keys, right_keys, at, found, options);
  const bool tests = terms.size() > 1;
  const auto there = FoldBalanced(std::move(terms), &Expr::And);
  if (type == JoinType::Inner || type == JoinType::LeftSemi) joined = joined.Filter(there);
  if (type == JoinType::LeftAnti) joined = joined.Filter(Coalesce({there, Lit(false)}).Not());
  std::vector<Expr> out;
  for (const auto& c : left.columns) out.push_back(Col(c.physical));
  if (type == JoinType::Inner || type == JoinType::Left) {
    for (auto c : right.columns) {
      c.nullable |= type == JoinType::Left;
      c.hidden |= merged.contains(c.physical);
      out.push_back(tests && type == JoinType::Left ? IfElse(there, Col(c.physical), LitNull(c.type)).Alias(c.physical) : Col(c.physical));
      columns.push_back(std::move(c));
    }
  }
  Relation rel{joined.Select(std::move(out)), std::move(columns)};
  source.joined = rel.query;
  source.columns = rel.columns;
  rel.inputs = std::make_shared<const JoinInputs>(std::move(source));
  return rel;
}

// Join the two inputs of an outer join (LEFT / RIGHT / FULL) or of a USING or NATURAL join. When it is
// planned again, its columns keep their physical names.
Relation PlanJoin(PlannerState& st, JoinInputs source) {
  if (source.asof) return PlanAsofJoin(st, std::move(source));
  Relation left = source.inputs[0], right = source.inputs[1];
  const struct { JoinType join_type; Position pos; } ref{*source.type, source.pos};
  const auto executed = !source.unmatched ? ref.join_type : ref.join_type == JoinType::Left ? JoinType::LeftAnti : JoinType::RightAnti;
  // A column of a side in the rows of the join, by itself or in another expression.
  const auto value = [&](const ColumnRef& c, bool of_right) {
    return source.unmatched && of_right == (ref.join_type == JoinType::Left) ? LitNull(c.type) : Col(c.physical);
  };
  const auto remember = [&](Relation out) {
    if (source.unmatched) {
      // What the application has noted at a table or a column, the metadata, stays as in the join that this one replaces.
      const auto& before = source.joined->schema();
      auto schema = out.query.schema();
      bool changed = std::exchange(schema.metadata, before.metadata) != before.metadata;
      for (auto& field : schema.fields)
        if (const auto at = std::ranges::find(before.fields, field.name, &Field::name); at != before.fields.end())
          changed |= std::exchange(field.metadata, at->metadata) != at->metadata;
      if (changed) out.query = detail::QueryAccess::WithSchema(out.query, std::move(schema));
      return out;  // Further conditions stay above it.
    }
    source.joined = out.query;
    source.columns = out.columns;
    out.inputs = std::make_shared<const JoinInputs>(std::move(source));
    return out;
  };

  if (!source.using_columns.empty()) {
    // USING (col1, col2, ...)
    const auto& using_cols = source.using_columns;
    std::vector<std::string> lkeys, rkeys;
    std::vector<Expr> lproj, rproj;
    for (const auto& c : left.columns) lproj.push_back(Col(c.physical));
    for (const auto& c : right.columns) rproj.push_back(Col(c.physical));

    struct UsingPair {
      size_t l_idx;
      size_t r_idx;
      Type common;
      std::string display_name;
    };
    std::vector<UsingPair> pairs;
    std::set<size_t> l_used, r_used;
    for (const auto& uname : using_cols) {
      const auto* lc = ResolveColumn(left.columns, "", uname, ref.pos);
      const auto* rc = ResolveColumn(right.columns, "", uname, ref.pos);
      RequireReadable(*lc, ref.pos);
      RequireReadable(*rc, ref.pos);
      const size_t li = static_cast<size_t>(lc - left.columns.data());
      const size_t ri = static_cast<size_t>(rc - right.columns.data());
      const Type common = lc->untyped_null ? rc->type
                        : rc->untyped_null ? lc->type
                                           : CommonSqlType(lc->type, rc->type, ref.pos);
      if (lc->untyped_null && rc->untyped_null) st.types_depend = true;
      if (lc->untyped_null && !rc->untyped_null) RecordParamTypeIndices(st, lc->untyped_params, common);
      if (rc->untyped_null && !lc->untyped_null) RecordParamTypeIndices(st, rc->untyped_params, common);
      std::string lk = st.FreshCol("__uk");
      std::string rk = st.FreshCol("__uk");
      lproj.push_back((lc->untyped_null ? RewriteUntypedNullExpr(BareNullOf(*lc), common) : SqlCast(Col(lc->physical), lc->type, common, ref.pos)).Alias(lk));
      rproj.push_back((rc->untyped_null ? RewriteUntypedNullExpr(BareNullOf(*rc), common) : SqlCast(Col(rc->physical), rc->type, common, ref.pos)).Alias(rk));
      lkeys.push_back(std::move(lk));
      rkeys.push_back(std::move(rk));
      pairs.push_back({li, ri, common, lc->name});
      l_used.insert(li);
      r_used.insert(ri);
    }
    left.query = left.query.Select(std::move(lproj));
    right.query = right.query.Select(std::move(rproj));
    Query joined = KeepLeft(st, left.query, right.query, executed)
        ? right.query.Join(left.query, rkeys, lkeys, FlipJoinType(executed))
        : left.query.Join(right.query, lkeys, rkeys, executed);
    if (ref.join_type == JoinType::LeftSemi || ref.join_type == JoinType::LeftAnti) {
      // Semi and anti joins output only the left input; there is no merged key.
      std::vector<Expr> left_only;
      for (const auto& c : left.columns) left_only.push_back(Col(c.physical));
      return remember({joined.Select(std::move(left_only)), std::move(left.columns)});
    }
    if (ref.join_type == JoinType::RightSemi || ref.join_type == JoinType::RightAnti) {
      std::vector<Expr> right_only;
      for (const auto& c : right.columns) right_only.push_back(Col(c.physical));
      return remember({joined.Select(std::move(right_only)), std::move(right.columns)});
    }

    // Output columns: coalesced USING columns first (unqualified, visible to SELECT *),
    // then non-USING left columns, then non-USING right columns, plus hidden qualified originals.
    std::vector<Expr> out_proj;
    std::vector<ColumnRef> out_cols;
    for (const auto& up : pairs) {
      const auto& lc = left.columns[up.l_idx];
      const auto& rc = right.columns[up.r_idx];
      std::string merged_p = source.columns.empty() ? st.FreshCol("__c") : source.columns[out_cols.size()].physical;
      const auto converted = [&](const ColumnRef& c, bool of_right) {
        auto column = value(c, of_right);
        if (!c.untyped_null) return SqlCast(std::move(column), c.type, up.common, ref.pos);
        // An anti join has no column of the other side.
        return detail::ExprAccess::Get(column).op == detail::Op::TypedNull ? LitNull(up.common) : RewriteUntypedNullExpr(BareNullOf(c), up.common);
      };
      Expr l_cast = converted(lc, false), r_cast = converted(rc, true);
      const bool merged_untyped = lc.untyped_null && rc.untyped_null;
      std::vector<size_t> merged_params;
      if (merged_untyped) {
        for (size_t idx : lc.untyped_params) AppendUniqueParam(merged_params, idx);
        for (size_t idx : rc.untyped_params) AppendUniqueParam(merged_params, idx);
      }
      out_proj.push_back(Coalesce({std::move(l_cast), std::move(r_cast)}).Alias(merged_p));
      out_cols.push_back({"", "", up.display_name, detail::FoldAscii(up.display_name), merged_p, up.common, true, false,
                          merged_untyped, IsWhole(lc.type, lc.whole) && IsWhole(rc.type, rc.whole), std::move(merged_params)});
      out_cols.back().second_name = lc.second_name && rc.second_name;  // The first names stay visible.
      out_cols.back().plain_null = lc.plain_null && rc.plain_null;
      for (const ColumnRef* side : {&lc, &rc}) {
        auto& behind = out_cols.back().merged_from;
        if (side->merged_from.empty()) behind.push_back(side->physical);
        else behind.insert(behind.end(), side->merged_from.begin(), side->merged_from.end());
      }
    }
    const bool left_nulls = (ref.join_type == JoinType::Right || ref.join_type == JoinType::Full);
    const bool right_nulls = (ref.join_type == JoinType::Left || ref.join_type == JoinType::Full);
    for (size_t i = 0; i < left.columns.size(); ++i) {
      auto c = left.columns[i];
      if (left_nulls) c.nullable = true;
      if (l_used.count(i)) c.hidden = true;
      out_proj.push_back(value(c, false).Alias(c.physical));
      out_cols.push_back(std::move(c));
    }
    for (size_t i = 0; i < right.columns.size(); ++i) {
      auto c = right.columns[i];
      if (right_nulls) c.nullable = true;
      if (r_used.count(i)) c.hidden = true;
      out_proj.push_back(value(c, true).Alias(c.physical));
      out_cols.push_back(std::move(c));
    }
    return remember({joined.Select(std::move(out_proj)), std::move(out_cols)});
  }

  // Explicit ON predicate on outer join:
  // - Push RHS-only ON conjuncts to RHS for LEFT JOIN (TPC-H Q13!)
  // - Push LHS-only ON conjuncts to LHS for RIGHT JOIN
  // - Never push ON conjuncts on FULL JOIN
  std::vector<std::pair<ExprAst, ExprAst>> eqs;
  std::vector<ExprAst> residuals, one_side;
  for (const auto& c : source.on) {
    const bool touches_l = ReferencesInner(c, left.columns);
    const bool touches_r = ReferencesInner(c, right.columns);
    const auto* side = ref.join_type == JoinType::Left && touches_r && !touches_l    ? &right
                       : ref.join_type == JoinType::Right && touches_l && !touches_r ? &left
                                                                                     : nullptr;
    // FULL JOIN tests its conditions only on rows that meet the others. One that can fail stays there.
    if (side && (!source.was_full || IsNonThrowingBound(side->columns, BindCondition(st, c, side->columns)))) {
      one_side.push_back(c);
      continue;
    }
    if (c.kind == ExprKind::Binary && c.text == "=" && c.args.size() == 2) {
      const bool l0 = ReferencesInner(c.args[0], left.columns);
      const bool r0 = ReferencesInner(c.args[0], right.columns);
      const bool l1 = ReferencesInner(c.args[1], left.columns);
      const bool r1 = ReferencesInner(c.args[1], right.columns);
      if (l0 && !r0 && r1 && !l1) { eqs.emplace_back(c.args[0], c.args[1]); continue; }
      if (r0 && !l0 && l1 && !r1) { eqs.emplace_back(c.args[1], c.args[0]); continue; }
    }
    residuals.push_back(c);
  }
  const auto only_in = [](const Relation& side, const Relation& other) {
    return [&](const ExprAst& ast) { return ReferencesInner(ast, other.columns) ? nullptr : PlainColumn(side.columns, ast); };
  };
  if (eqs.empty()) eqs = TakeKeysWithNulls(residuals, only_in(left, right), only_in(right, left));
  if (auto& side = ref.join_type == JoinType::Left ? right : left; !one_side.empty())
    side = FilterRelation(st, std::move(side), std::move(one_side));
  std::vector<std::string> lkeys, rkeys;
  std::vector<Expr> lproj, rproj;
  for (const auto& c : left.columns) lproj.push_back(Col(c.physical));
  for (const auto& c : right.columns) rproj.push_back(Col(c.physical));
  bool plain_keys = true;
  for (const auto& [la, ra] : eqs) {
    auto lb = BindExpr(st, la, left.columns);
    auto rb = BindExpr(st, ra, right.columns);
    auto [lu, ru] = UnifyPair(st, std::move(lb), std::move(rb), la.pos);
    if (lu.type.is_floating() || lu.type.is_nested() || detail::ExprAccess::Get(lu.expr).op != detail::Op::Column ||
        detail::ExprAccess::Get(ru.expr).op != detail::Op::Column) plain_keys = false;
    std::string lk = st.FreshCol("__jk");
    std::string rk = st.FreshCol("__jk");
    auto [lkey, rkey] = LookUpKeys(left.columns, std::move(lu.expr), right.columns, std::move(ru.expr));
    lproj.push_back(std::move(lkey).Alias(lk));
    rproj.push_back(std::move(rkey).Alias(rk));
    lkeys.push_back(std::move(lk));
    rkeys.push_back(std::move(rk));
  }
  left.query = left.query.Select(std::move(lproj));
  right.query = right.query.Select(std::move(rproj));

  const bool left_nulls = (ref.join_type == JoinType::Right || ref.join_type == JoinType::Full);
  const bool right_nulls = (ref.join_type == JoinType::Left || ref.join_type == JoinType::Full);
  std::vector<ColumnRef> combined;
  combined.reserve(left.columns.size() + right.columns.size());
  for (auto c : left.columns) { if (left_nulls) c.nullable = true; combined.push_back(std::move(c)); }
  for (auto c : right.columns) { if (right_nulls) c.nullable = true; combined.push_back(std::move(c)); }

  std::vector<Expr> res_terms;
  for (const auto& r : residuals) {
    auto rb = CoerceTo(st, BindExpr(st, r, combined, nullptr, nullptr, Type::Boolean), Type::Boolean, r.pos);
    res_terms.push_back(std::move(rb.expr));
  }
  std::optional<Expr> res_expr;
  if (!res_terms.empty()) res_expr = FoldBalanced(std::move(res_terms), &Expr::And);
  if (eqs.empty() && !res_expr) res_expr = Lit(true);
  const auto type = eqs.empty() && ref.join_type == JoinType::Inner ? JoinType::Cross : executed;

  // Without keys, the order matters even more: the input kept in memory cannot spill. And then nothing drops a row before the join tests it, so a
  // RIGHT JOIN is as free as one of all pairs.
  const bool free = eqs.empty() && type == JoinType::Right;
  Query joined = KeepLeft(st, left.query, right.query, free ? JoinType::Cross : type, combined, res_expr)
      ? right.query.Join(left.query, rkeys, lkeys, FlipJoinType(type), res_expr)
      : left.query.Join(right.query, lkeys, rkeys, type, res_expr);
  // Semi and anti joins output only the matching side's input.
  if (ref.join_type == JoinType::LeftSemi || ref.join_type == JoinType::LeftAnti) {
    combined.resize(left.columns.size());
  } else if (ref.join_type == JoinType::RightSemi || ref.join_type == JoinType::RightAnti) {
    combined.erase(combined.begin(), combined.begin() + static_cast<std::ptrdiff_t>(left.columns.size()));
  }
  std::vector<Expr> clean;
  clean.reserve(combined.size());
  for (size_t i = 0; i < combined.size(); ++i) clean.push_back(value(combined[i], i >= left.columns.size()).Alias(combined[i].physical));
  Relation out{joined.Select(std::move(clean)), std::move(combined)};
  if (!st.inferred_params && plain_keys && !res_expr && !source.unmatched &&
      (ref.join_type == JoinType::Left || ref.join_type == JoinType::Right)) {
    if (ref.join_type == JoinType::Right) {
      std::swap(left, right);
      std::swap(lkeys, rkeys);
    }
    if (!left.keys.empty() && FilteredScan(right.query)) {
      out.outer_join = std::make_shared<const OuterJoin>(
          OuterJoin{std::move(left), std::move(right), std::move(lkeys), std::move(rkeys), out.query});
    }
  }
  return remember(std::move(out));
}

// Plan an explicit outer join (LEFT / RIGHT / FULL) or a USING or NATURAL join.
Relation PlanOuterOrUsingJoin(PlannerState& st, const TableRefAst& ref) {
  JoinInputs source{.type = ref.join_type, .using_columns = ref.using_cols, .pos = ref.pos, .asof = ref.asof};
  source.inputs.push_back(PlanSingleTableRef(st, *ref.left));
  source.inputs.push_back(PlanSingleTableRef(st, *ref.right));
  if (ref.natural) source.using_columns = NaturalJoinColumns(source.inputs[0], source.inputs[1], ref.pos);
  if (ref.on) {
    // A name that both sides have is ambiguous, so settle the names before a side gets a condition.
    std::vector<ColumnRef> both = source.inputs[0].columns;
    both.insert(both.end(), source.inputs[1].columns.begin(), source.inputs[1].columns.end());
    auto on = *ref.on;
    SettleOnNames(on, both);
    std::vector<const ExprAst*> conjuncts;
    SplitConjuncts(on, conjuncts);
    for (const auto* c : conjuncts) source.on.push_back(*c);
  }
  return PlanJoin(st, std::move(source));
}

// Plan inner joins on ON conditions without subqueries, and remember what they join.
Relation PlanInnerJoins(PlannerState& st, std::vector<Relation> leaves, std::vector<ExprAst> on) {
  JoinInputs source{.inputs = leaves, .on = on};
  std::vector<ExprAst> leftover;
  Relation out = PlanInnerRegion(st, std::move(leaves), std::move(on), leftover);
  KeepRowsWhere(st, out, leftover);
  source.joined = out.query;
  out.inputs = std::make_shared<const JoinInputs>(std::move(source));
  return out;
}

// The joins that `rel` still is the output of.
const JoinInputs* InputsOf(const Relation& rel) {
  return rel.inputs && SameQuery(rel.query, *rel.inputs->joined) ? rel.inputs.get() : nullptr;
}

void CollectColumns(const detail::ExprNode& node, std::set<std::string>& names) {
  if (node.op == detail::Op::Column) names.insert(node.name);
  if (node.left) CollectColumns(*node.left, names);
  if (node.right) CollectColumns(*node.right, names);
  if (node.otherwise) CollectColumns(*node.otherwise, names);
  for (const auto& field : node.fields) CollectColumns(*field.second, names);
}

// What an expression can be in a row where the columns in `nulls` are null, and those in `values` are not. For one that is not
// Boolean, `yes` and `no` both stand for any value. Whatever is not known here can be anything.
struct Outcomes {
  bool yes = true, no = true, null = true;
};
Outcomes OutcomesWithNulls(const detail::ExprNode& e, const std::set<std::string>& nulls, const std::set<std::string>& values = {}) {
  detail::CheckStack();
  using detail::Op;
  constexpr Outcomes kNull{false, false, true};
  const auto of = [&](const auto& operand) { return operand ? OutcomesWithNulls(*operand, nulls, values) : Outcomes{}; };
  const auto is_null = [](const Outcomes& o) { return !o.yes && !o.no; };
  const auto left = of(e.left), right = of(e.right);
  switch (e.op) {
    case Op::Column: return nulls.contains(e.name) ? kNull : Outcomes{true, true, !values.contains(e.name)};
    case Op::TypedNull: return kNull;
    case Op::Literal: return e.type == Type::Boolean ? Outcomes{e.value != 0, e.value == 0, false} : Outcomes{true, true, false};
    case Op::Alias: return left;
    case Op::And: return {left.yes && right.yes, left.no || right.no, left.null || right.null};
    case Op::Or: return {left.yes || right.yes, left.no && right.no, left.null || right.null};
    case Op::Not: return {left.no, left.yes, left.null};
    case Op::IsNull: return {left.null, left.yes || left.no, false};
    case Op::IsNotNull: return {left.yes || left.no, left.null, false};
    case Op::Between:  // `right` and `otherwise` are the bounds
      if (is_null(left)) return kNull;
      return {!is_null(right) && !is_null(of(e.otherwise)), true, true};
    // Null if any operand is.
    case Op::Less: case Op::LessEqual: case Op::Equal: case Op::NotEqual:
    case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Divide: case Op::IntDivide: case Op::Modulo:
    case Op::Negate: case Op::Abs: case Op::Cast: case Op::IsIn: case Op::InExprs:
    case Op::Like: case Op::StartsWith: case Op::EndsWith: case Op::Contains: case Op::FindText:
    case Op::Lower: case Op::Upper: case Op::Length: case Op::Substr: case Op::Trim:
    case Op::Year: case Op::Month: case Op::Day: case Op::DateTrunc: case Op::TimeBucket: case Op::LastDay: case Op::AtTimeZone: case Op::DateAddDays: case Op::DateDiffDays:
      return is_null(left) || is_null(right) ? kNull : Outcomes{};
    default: return {};
  }
}

// Whether something below the filters of `rel` can fail, so that fewer rows there could hide an error.
bool CanFailBelow(PlannerState& st, const Relation& rel) {
  detail::CheckStack();
  const auto* joins = InputsOf(rel);
  if (!joins) return !CanSafelyPushFilterOntoLeaf(rel.query);
  std::vector<ColumnRef> columns;
  for (const auto& input : joins->inputs) columns.insert(columns.end(), input.columns.begin(), input.columns.end());
  return std::ranges::any_of(joins->on, [&](const ExprAst& c) { return !IsNonThrowingBound(columns, BindCondition(st, c, columns), detail::Overflow::MayHide); }) ||
         std::ranges::any_of(joins->using_columns, [&](const std::string& name) {
           return ResolveColumn(joins->inputs[0].columns, "", name, joins->pos)->type !=
                  ResolveColumn(joins->inputs[1].columns, "", name, joins->pos)->type;
         }) ||
         std::ranges::any_of(joins->inputs, [&](const Relation& input) { return CanFailBelow(st, input); });
}

// Where conditions on the output of a join go. The join itself may have to keep fewer rows with them.
struct PlacedConditions {
  JoinInputs source;
  std::array<std::vector<ExprAst>, 2> below;
  std::vector<ExprAst> above;
};

// The names and the order of `known` for columns that are among them. A join that is planned again from its inputs has
// those that it had before PlanUnnestJoin changed them.
void KeepNames(std::vector<ColumnRef>& columns, const std::vector<ColumnRef>& known) {
  const auto take = [](ColumnRef& c, const ColumnRef& from) {
    c.folded_name = from.folded_name;
    c.folded_qualifier = from.folded_qualifier;
  };
  if (std::ranges::equal(columns, known, {}, &ColumnRef::physical, &ColumnRef::physical)) {
    for (size_t i = 0; i < columns.size(); ++i) take(columns[i], known[i]);
    return;
  }
  std::unordered_map<std::string_view, size_t> places;
  for (size_t i = 0; i < known.size(); ++i) places.emplace(known[i].physical, i);
  const auto place = [&](const ColumnRef& c) {
    const auto found = places.find(c.physical);
    return found == places.end() ? known.size() : found->second;
  };
  std::ranges::stable_sort(columns, {}, place);
  for (auto& c : columns)
    if (const auto at = place(c); at < known.size()) take(c, known[at]);
}

// Whether `conditions`, which stay above an outer join, leave only those of its rows that have no match, as in
// `a LEFT JOIN b ON a.k = b.k WHERE b.k IS NULL`. An anti join gives these without making a row for each match first. `other` is the side whose
// columns are null in them. In a row with a match, a column of it is not null if it has no nulls at all, or if ON would not be true for a null.
// Nobody may miss an error then: of ON, which no longer sees each pair, of the other side, whose columns nobody reads any more, and of a
// condition that a row with a match would have met.
bool LeavesUnmatched(PlannerState& st, const Relation& rel, const JoinInputs& source, size_t other, std::span<const Expr> conditions) {
  std::set<std::string> reads, values;
  for (const auto& c : conditions) CollectColumns(detail::ExprAccess::Get(c), reads);
  std::vector<Expr> on;
  for (const auto& c : source.on) on.push_back(BindCondition(st, c, rel.columns));
  const auto& input = source.inputs[other];
  for (const auto& c : input.columns)
    if (reads.contains(c.physical) &&
        (detail::QueryAccess::HasNoNulls(input.query, c.physical) ||
         std::ranges::any_of(on, [&](const Expr& e) { return !OutcomesWithNulls(detail::ExprAccess::Get(e), {c.physical}).yes; })))
      values.insert(c.physical);
  for (const auto& name : source.using_columns) {
    const auto *key = ResolveColumn(input.columns, "", name, source.pos), *partner = ResolveColumn(source.inputs[1 - other].columns, "", name, source.pos);
    if (key->type != partner->type) return false;  // One of the two is cast, and that can fail.
    values.insert(key->physical);
  }
  const auto safe = [&](const Expr& e) { return IsNonThrowingBound(rel.columns, e, detail::Overflow::MayHide); };
  // Each condition sees the rows that those before it leave. So those after the one that decides have never seen a match.
  const auto decides = std::ranges::find_if(conditions, [&](const Expr& e) { return !OutcomesWithNulls(detail::ExprAccess::Get(e), {}, values).yes; });
  return decides != conditions.end() && std::all_of(conditions.begin(), decides + 1, safe) && std::ranges::all_of(on, safe) && !CanFailInside(input.query);
}

// A condition goes below the join `rel` where that gives the same rows and no new error. Those in `later`
// still have to hold further up, so they only tell which rows the join need not keep. An outer join
// that keeps none becomes inner joins, which hold the conditions themselves.
PlacedConditions PlaceTogether(PlannerState& st, const Relation& rel, std::vector<ExprAst> preds,
                               const std::vector<Expr>& later) {
  PlacedConditions out{.source = *rel.inputs};
  auto& [source, below, above] = out;
  std::array<std::set<std::string>, 2> columns;
  for (size_t side = 0; side < 2; ++side)
    for (const auto& c : source.inputs[side].columns) columns[side].insert(c.physical);
  std::vector<Expr> bound;
  for (auto& p : preds) {
    bound.push_back(BindCondition(st, p, rel.columns));
    SettleOnNames(st, p, {{rel.query, rel.columns}}, {0});
  }

  // Whether the join keeps a row of this side that has no match. The other side is all null there.
  std::array keeps{source.type == JoinType::Left || source.type == JoinType::Full,
                   source.type == JoinType::Right || source.type == JoinType::Full};
  const bool outer = keeps[0] || keeps[1];
  for (const auto* conditions : {&std::as_const(bound), &later})
    for (const auto& p : *conditions)
      for (size_t side = 0; side < 2; ++side)
        keeps[side] = keeps[side] && OutcomesWithNulls(detail::ExprAccess::Get(p), columns[1 - side]).yes;
  source.was_full = source.was_full || source.type == JoinType::Full;
  if (outer) source.type = keeps[0] ? (keeps[1] ? JoinType::Full : JoinType::Left) : keeps[1] ? JoinType::Right : JoinType::Inner;
  // Among other inner joins, a condition in ON that reads one table is tested on all rows of that table.
  // One that can fail has to see only those that meet the rest of ON, so its join stays as it is.
  const bool opens = outer && !source.asof && source.type == JoinType::Inner && source.using_columns.empty() &&
                     std::ranges::all_of(source.on, [&](const ExprAst& c) {
                       return IsNonThrowingBound(rel.columns, BindCondition(st, c, rel.columns));
                     });

  // A semi or anti join returns the columns of one side. Fewer rows of the other would change its answer.
  // And an ASOF JOIN would take another one in place of a row that is missing.
  const std::array returns{source.type != JoinType::RightSemi && source.type != JoinType::RightAnti,
                           source.type != JoinType::LeftSemi && source.type != JoinType::LeftAnti && !source.asof};

  // A column that USING merged here has the values of a side whose rows all have a match, or that is the
  // only one with unmatched rows. Equal floating-point values can differ: 0.0 equals -0.0.
  std::map<std::string, std::string> merged;
  if (returns[0] && returns[1] && (!keeps[0] || !keeps[1])) {
    const auto& side = source.inputs[keeps[1] ? 1 : 0].columns;
    for (size_t i = 0; i < source.using_columns.size(); ++i) {
      const auto* c = ResolveColumn(side, "", source.using_columns[i], source.pos);
      if (c->type == source.columns[i].type && !c->untyped_null && !c->type.is_floating())
        merged.emplace(source.columns[i].physical, c->physical);
    }
  }

  std::vector<Expr> bound_above;
  for (size_t i = 0; i < preds.size(); ++i) {
    std::set<std::string> reads;
    CollectColumns(detail::ExprAccess::Get(bound[i]), reads);
    // Binding can drop a column, as in x IN (NULL). The condition is bound again where it goes.
    ForEachColumn(std::as_const(preds[i]), [&](const ExprAst& c) { reads.insert(c.physical); });
    const bool safe = IsNonThrowingBound(rel.columns, bound[i]);
    const auto fits = [&](size_t side) {
      if (!returns[side]) return false;
      // Rows of this side that the join adds as nulls would stay.
      if (keeps[1 - side]) return false;
      // An error must come from a row that the condition would have seen above the join.
      if (!safe && !(keeps[side] && above.empty())) return false;
      return std::ranges::all_of(reads, [&](const std::string& name) {
        const auto found = merged.find(name);
        return columns[side].contains(found == merged.end() ? name : found->second);
      });
    };
    const size_t side = fits(0) || (opens && safe) ? 0 : fits(1) ? 1 : 2;
    if (side == 2) {
      above.push_back(std::move(preds[i]));
      bound_above.push_back(bound[i]);
      continue;
    }
    ForEachColumn(preds[i], [&](ExprAst& c) {
      if (const auto found = merged.find(c.physical); found != merged.end()) c.physical = found->second;
    });
    below[side].push_back(std::move(preds[i]));
  }

  if (const size_t other = keeps[0] ? 1 : 0; keeps[0] != keeps[1] && !source.asof && LeavesUnmatched(st, rel, source, other, bound_above)) {
    source.unmatched = true;
    // `b.k IS NULL` holds for all of these rows. One that can fail has to be tested all the same.
    std::vector<ExprAst> open;
    for (size_t i = 0; i < above.size(); ++i) {
      const auto now = OutcomesWithNulls(detail::ExprAccess::Get(bound_above[i]), columns[other]);
      if (now.no || now.null || !IsNonThrowingBound(rel.columns, bound_above[i], detail::Overflow::MayHide)) open.push_back(std::move(above[i]));
    }
    above = std::move(open);
  }
  if (opens) {
    // The same as if the query had JOIN here, so the tables of both sides can be joined in any order.
    JoinInputs inner;
    for (auto& input : source.inputs) {
      if (const auto* joins = InputsOf(input); joins && !joins->type) {
        inner.inputs.insert(inner.inputs.end(), joins->inputs.begin(), joins->inputs.end());
        inner.on.insert(inner.on.end(), joins->on.begin(), joins->on.end());
      } else {
        inner.inputs.push_back(std::move(input));
      }
    }
    for (auto* conditions : {&source.on, &below[0], &below[1]}) {
      std::ranges::move(*conditions, std::back_inserter(inner.on));
      conditions->clear();
    }
    source = std::move(inner);
    for (auto& input : source.inputs) KeepNames(input.columns, rel.columns);
  }
  return out;
}

// The same, but conditions that follow from an OR come after the others in `preds`. They must not hide an
// error that the others do not hide. So where something can fail, they are placed one after the other,
// and as soon as one condition has to stay above the join, the rest stays there as well.
PlacedConditions PlaceConditions(PlannerState& st, const Relation& rel, std::vector<ExprAst> preds,
                                 const std::vector<Expr>& later) {
  auto written = std::ranges::find(preds, true, &ExprAst::follows) - preds.begin();
  if (written == std::ssize(preds) || !CanFailBelow(st, rel)) return PlaceTogether(st, rel, std::move(preds), later);
  for (;; ++written) {
    auto placed = PlaceTogether(st, rel, {preds.begin(), preds.begin() + written}, later);
    if (placed.above.empty() && written < std::ssize(preds)) continue;
    placed.above.insert(placed.above.end(), preds.begin() + written, preds.end());
    return placed;
  }
}

Relation PlanPlaced(PlannerState& st, const Relation& rel, PlacedConditions placed) {
  auto& [source, below, above] = placed;
  for (size_t side = 0; side < 2; ++side)
    if (!below[side].empty()) source.inputs[side] = FilterRelation(st, std::move(source.inputs[side]), std::move(below[side]));
  Relation out = source.type ? PlanJoin(st, std::move(source))
                             : PlanInnerJoins(st, std::move(source.inputs), std::move(source.on));
  KeepNames(out.columns, rel.columns);
  KeepRowsWhere(st, out, above);
  return out;
}

// `rel` after `preds`, below the joins that it comes from where that is possible.
Relation FilterRelation(PlannerState& st, Relation rel, std::vector<ExprAst> preds) {
  detail::CheckStack();
  const auto* joins = st.inferred_params || preds.empty() ? nullptr : InputsOf(rel);
  if (joins && joins->type) return PlanPlaced(st, rel, PlaceConditions(st, rel, std::move(preds), {}));
  if (joins) {
    auto conditions = joins->on;
    std::vector<ExprAst> above;
    for (auto& p : preds)
      (IsNonThrowingBound(rel.columns, BindCondition(st, p, rel.columns)) ? conditions : above).push_back(std::move(p));
    if (above.size() < preds.size()) {
      Relation again = PlanInnerJoins(st, joins->inputs, std::move(conditions));
      KeepNames(again.columns, rel.columns);
      rel = std::move(again);
    }
    preds = std::move(above);
  }
  KeepRowsWhere(st, rel, preds);
  return rel;
}

Relation PlanWithConditions(PlannerState& st, const Relation& rel, WaitingConditions conditions) {
  return PlanPlaced(st, rel, PlaceConditions(st, rel, std::move(conditions.on_it), conditions.later));
}

// Inner joins that were planned before the tables beside them, as those of a LATERAL subquery that reads nothing of the tables
// before it. The conditions on them alone go into them. No condition may see a row that it did not see before, so nothing goes in
// that can fail, or if something in them can fail. After that they stay closed: their tables cannot be ordered with the others.
void FilterInnerJoins(PlannerState& st, std::vector<Relation>& leaves, size_t leaf, std::vector<ExprAst>& preds) {
  auto& rel = leaves[leaf];
  if (JoinsCanFail(st, rel)) return;
  std::vector<ExprAst> own, rest;
  for (auto& p : preds) {
    std::set<size_t> deps;
    if (!ContainsSubquery(p)) CollectLeafDeps(p, leaves, deps);
    const bool goes_in = deps.size() == 1 && deps.contains(leaf) && !CanFail(st, p, rel.columns);
    if (goes_in) SettleOnNames(st, p, {{rel.query, rel.columns}}, {0});
    (goes_in ? own : rest).push_back(std::move(p));
  }
  preds = std::move(rest);
  if (own.empty()) return;
  rel = FilterRelation(st, std::move(rel), std::move(own));
  rel.inputs = nullptr;
}

// Whether the tables of the inner joins in `leaf` have to join the others, so that all of them get a good order. That needs a
// condition between them, and none in all of these joins that can fail: in another order, it could see rows that it does not see now.
bool OrderWithOthers(PlannerState& st, const std::vector<Relation>& leaves, size_t leaf, const std::vector<ExprAst>& preds) {
  if (leaves.size() - 1 + leaves[leaf].inputs->inputs.size() > kMostTablesBesideLateral) return false;
  std::vector<ColumnRef> columns;
  for (const auto& l : leaves) columns.insert(columns.end(), l.columns.begin(), l.columns.end());
  bool connected = false;
  for (const auto& p : preds) {
    if (ContainsSubquery(p)) return false;
    std::set<size_t> deps;
    CollectLeafDeps(p, leaves, deps);
    // One on another table alone is tested on all of its rows in any order.
    if (CanFail(st, p, columns) && (deps.size() != 1 || deps.contains(leaf))) return false;
    connected = connected || (deps.size() > 1 && deps.contains(leaf));
  }
  return connected && std::ranges::none_of(leaves, [&](const Relation& l) { return JoinsCanFail(st, l); });
}

// The outer joins among tables that inner joins connect. Each gets the conditions on it alone, which are
// returned if they cannot fail. One that turns out to be an inner join gives its tables and conditions
// to the others.
std::vector<std::optional<WaitingConditions>> OpenOuterJoins(PlannerState& st, std::vector<Relation>& leaves,
                                                             std::vector<ExprAst>& preds) {
  std::vector<std::optional<WaitingConditions>> waiting;
  for (size_t i = 0; i < leaves.size();) {
    if (const auto* joins = InputsOf(leaves[i]); st.inferred_params || !joins || !joins->type) {
      if (!st.inferred_params && joins) {
        if (OrderWithOthers(st, leaves, i, preds)) {
          const Relation rel = leaves[i];
          auto inputs = joins->inputs;  // They can have other names for these columns.
          for (auto& input : inputs) KeepNames(input.columns, rel.columns);
          preds.insert(preds.begin(), joins->on.begin(), joins->on.end());
          const auto at = leaves.erase(leaves.begin() + static_cast<std::ptrdiff_t>(i));
          leaves.insert(at, std::make_move_iterator(inputs.begin()), std::make_move_iterator(inputs.end()));
          continue;
        }
        FilterInnerJoins(st, leaves, i, preds);
      }
      waiting.emplace_back();
      ++i;
      continue;
    }
    std::vector<ColumnRef> columns;
    for (const auto& leaf : leaves) columns.insert(columns.end(), leaf.columns.begin(), leaf.columns.end());
    std::vector<ExprAst> own, rest;
    std::vector<Expr> later;
    for (auto& p : preds) {
      std::set<size_t> deps;
      if (!ContainsSubquery(p)) CollectLeafDeps(p, leaves, deps);
      const bool reads = deps.contains(i);
      if (reads && deps.size() > 1) later.push_back(BindCondition(st, p, columns));
      (reads && deps.size() == 1 ? own : rest).push_back(std::move(p));
    }
    preds = std::move(rest);
    auto placed = PlaceConditions(st, leaves[i], own, later);
    if (placed.source.type || !placed.above.empty()) {
      auto& conditions = waiting.emplace_back();
      if (std::ranges::any_of(own, [&](const ExprAst& p) {
            return !IsNonThrowingBound(leaves[i].columns, BindCondition(st, p, leaves[i].columns), detail::Overflow::MayHide);
          })) {
        // A condition that is found later must not hide its error.
        leaves[i] = PlanPlaced(st, leaves[i], std::move(placed));
      } else if (!own.empty() || placed.source.type != leaves[i].inputs->type) {
        conditions = {std::move(own), std::move(later)};
      }
      ++i;
      continue;
    }
    // Its own outer joins come next.
    auto& inputs = placed.source.inputs;
    auto& on = placed.source.on;
    const auto at = leaves.erase(leaves.begin() + static_cast<std::ptrdiff_t>(i));
    leaves.insert(at, std::make_move_iterator(inputs.begin()), std::make_move_iterator(inputs.end()));
    preds.insert(preds.begin(), std::make_move_iterator(on.begin()), std::make_move_iterator(on.end()));
  }
  return waiting;
}

[[noreturn]] void FailUnknownTableFunction(PlannerState& st, const TableRefAst& ref) {
  st.unknown_function = true;
  const auto written = [](const std::string& name) {
    if (std::ranges::all_of(name, [](unsigned char c) { return std::isalnum(c) || c == '_'; })) return name;
    std::string quoted = "\"";
    for (const char c : name) quoted += c == '"' ? "\"\"" : std::string(1, c);
    return quoted + '"';
  };
  std::string name;
  for (const auto* part : {&ref.catalog, &ref.schema})
    if (!part->empty()) name += written(*part) + ".";
  name += written(ref.name);
  std::string message = "unknown table function: " + name;
  // Up to 0.5.1, main.t(x, y) was the table main.t with other names for its columns.
  if (!ref.func_args.empty() && ref.arg_names.empty() && std::ranges::all_of(ref.func_args, [](const ExprAst& arg) {
        return arg.kind == ExprKind::Column && arg.qualifier.empty();
      })) {
    message += "; to name the columns of a table, write " + name + " AS " + written(ref.name) + "(";
    for (const auto& arg : ref.func_args) message += (&arg == &ref.func_args.front() ? "" : ", ") + written(arg.text);
    message += ")";
  }
  Fail(ref.pos, message, ErrorCode::NotImplemented);
}

}  // namespace

// The functions for FROM are in the session's own schema main, whether or not a call says so.
void CheckTableFunctionSchema(PlannerState& st, const TableRefAst& ref) {
  const auto is = [](const std::string& written, const std::string& own) {
    return written.empty() || detail::FoldAscii(written) == detail::FoldAscii(own);
  };
  const auto& own = *st.catalog.main_catalog;
  if (!is(ref.schema, own.default_schema()) || !is(ref.catalog, own.default_catalog())) FailUnknownTableFunction(st, ref);
}

// Only functions of the host have names for their arguments, and read_parquet for its options. No other call may ignore one.
void RefuseArgumentNames(PlannerState& st, const TableRefAst& ref) {
  if (ref.arg_names.empty()) return;
  const auto fn = detail::FoldAscii(ref.name);
  if (fn == "read_parquet") return (void)OptionsOf(ref);
  if (IsDiagnosticsTableFunction(fn)) Fail(ref.arg_names.back().pos, "table function '" + fn + "' takes no arguments");
  if (fn == "quixote_functions") Fail(ref.arg_names.back().pos, "table function 'quixote_functions' takes no arguments");
  if (fn != "range" && fn != "generate_series" && fn != "unnest" && !(fn.starts_with("read_") && KnownFileFormat(fn.substr(5))))
    FailUnknownTableFunction(st, ref);
  Fail(ref.arg_names.back().pos, "table function '" + fn + "' takes its arguments by position only", ErrorCode::NotImplemented);
}

namespace {

Relation PlanSingleTableRef(PlannerState& st, const TableRefAst& ref) {
  detail::CheckStack(ref.nesting);
  switch (ref.kind) {
    case TableRefKind::Table: {
      if (ref.planned) return *ref.planned;
      return ResolveNamedTable(st, ref);
    }
    case TableRefKind::Subquery:
    case TableRefKind::Summary: {
      Relation sub = [&] {
        const WithoutTablesBeside scopes(st);
        auto rows = ref.subquery ? PlanQuery(st, *ref.subquery) : PlanFromClause(st, ref.left.get());
        return ref.kind == TableRefKind::Summary ? PlanSummary(st, std::move(rows), ref.pos) : rows;
      }();
      std::vector<ColumnRef> cols;
      const auto* aliases = ref.column_aliases.empty() ? nullptr : &ref.column_aliases;
      Query q = RenameToFresh(st, sub.query, ref.alias, cols, aliases);
      for (size_t i = 0; i < cols.size() && i < sub.columns.size(); ++i) {
        cols[i].untyped_null = sub.columns[i].untyped_null;
        cols[i].plain_null = sub.columns[i].plain_null;
        cols[i].untyped_parts = sub.columns[i].untyped_parts;
        cols[i].whole = sub.columns[i].whole;
        cols[i].untyped_params = sub.columns[i].untyped_params;
        // Clauses after a parenthesized query still see the names it wrote.
        if (const auto& c = sub.columns[i]; ref.parenthesized && !c.written_name.empty()) {
          cols[i].name = c.written_name;
          cols[i].folded_name = detail::FoldAscii(c.written_name);
        }
      }
      return {std::move(q), std::move(cols)};
    }
    case TableRefKind::TableFunc: {
      CheckTableFunctionSchema(st, ref);
      const auto fn = detail::FoldAscii(ref.name);
      if (const auto host = FindTableFunction(st, fn)) return CallTableFunction(st, host->name, host->function, ref);
      RefuseArgumentNames(st, ref);
      if (fn == "quixote_functions") {
        if (!ref.func_args.empty()) Fail(ref.pos, "table function 'quixote_functions' takes no arguments");
        std::vector<ColumnRef> cols;
        const auto* aliases = ref.column_aliases.empty() ? nullptr : &ref.column_aliases;
        Query scan = detail::QueryAccess::Make(st.session, std::make_shared<detail::Input>(MakeFunctionsScan(st.catalog)));
        Query q = RenameToFresh(st, std::move(scan), ref.alias.empty() ? fn : ref.alias, cols, aliases);
        return {std::move(q), std::move(cols)};
      }
      if (auto series = PlanSeries(st, ref)) return std::move(*series);
      if (IsUnnest(ref)) return PlanUnnest(st, ref, PlanFromClause(st, nullptr), false);
      if (auto diag = MakeDiagnosticsScan(st.session, fn)) {
        if (!ref.func_args.empty()) Fail(ref.pos, "table function '" + fn + "' takes no arguments");
        Query q = detail::QueryAccess::Make(st.session, std::make_shared<detail::Input>(std::move(diag)));
        std::vector<ColumnRef> cols;
        const auto* aliases = ref.column_aliases.empty() ? nullptr : &ref.column_aliases;
        q = RenameToFresh(st, q, ref.alias.empty() ? fn : ref.alias, cols, aliases);
        return {std::move(q), std::move(cols)};
      }
      const auto format = fn.starts_with("read_") ? fn.substr(5) : std::string();
      if (!KnownFileFormat(format)) FailUnknownTableFunction(st, ref);
      const auto hooks = FormatHooks(st, format, ref.pos);
      Query q = ScanFiles(st, hooks, format, ExtractFilePaths(st, ref, format), OptionsOf(ref));
      std::vector<ColumnRef> cols;
      const auto* aliases = ref.column_aliases.empty() ? nullptr : &ref.column_aliases;
      q = RenameToFresh(st, q, ref.alias.empty() ? fn : ref.alias, cols, aliases);
      return {std::move(q), std::move(cols)};
    }
    case TableRefKind::Join: {
      if (IsContiguousInnerJoinTree(ref)) {
        std::vector<Relation> leaves;
        std::vector<ExprAst> preds, leftover;
        CollectInnerRegion(st, ref, leaves, preds);
        if (std::ranges::none_of(preds, ContainsSubquery)) return PlanInnerJoins(st, std::move(leaves), std::move(preds));
        Relation rel = PlanInnerRegion(st, std::move(leaves), std::move(preds), leftover);
        for (const auto& p : leftover) {
          ExprAst rw = DecorrelatePredicate(st, rel, p, true);
          KeepRowsWhere(st, rel, {rw});
        }
        return rel;
      }
      if (IsLateralJoin(ref)) return PlanLateralJoin(st, ref, [](const auto&) { return std::vector<ExprAst>(); });
      return PlanOuterOrUsingJoin(st, ref);
    }
  }
  Fail(ref.pos, "unsupported table reference");
}

}  // namespace

// The operands of a top-level AND, or the predicate itself. One without subqueries stays whole.
std::vector<ExprAst> Conjuncts(const ExprAst& pred) {
  if (!ContainsSubquery(pred)) return {pred};
  std::vector<const ExprAst*> list;
  SplitConjuncts(pred, list);
  std::vector<ExprAst> out;
  for (const auto* p : list) out.push_back(*p);
  return out;
}

bool CanFail(PlannerState& st, const ExprAst& condition, const std::vector<ColumnRef>& columns) {
  return !IsNonThrowingBound(columns, BindCondition(st, condition, columns));
}

size_t TablesToOrder(const Relation& rel) {
  detail::CheckStack();
  const auto* joins = InputsOf(rel);
  if (!joins || joins->type) return 1;
  size_t tables = 0;
  for (const auto& input : joins->inputs) tables += TablesToOrder(input);
  return tables;
}

bool JoinsCanFail(PlannerState& st, const Relation& rel) {
  detail::CheckStack();
  const auto* joins = InputsOf(rel);
  if (!joins) return false;
  std::vector<ColumnRef> columns;
  for (const auto& input : joins->inputs) columns.insert(columns.end(), input.columns.begin(), input.columns.end());
  return std::ranges::any_of(joins->on, [&](const ExprAst& p) { return CanFail(st, p, columns); }) ||
         std::ranges::any_of(joins->using_columns, [&](const std::string& name) {  // One of the two is cast.
           return ResolveColumn(joins->inputs[0].columns, "", name, joins->pos)->type !=
                  ResolveColumn(joins->inputs[1].columns, "", name, joins->pos)->type;
         }) ||
         std::ranges::any_of(joins->inputs, [&](const Relation& input) { return JoinsCanFail(st, input); });
}

// Filters `rel` by WHERE, HAVING or QUALIFY conjuncts. Conjuncts without subqueries run first, so a
// decorrelated scalar subquery only sees (and checks cardinality for) surviving rows.
void ApplyConjuncts(PlannerState& st, Relation& rel, std::vector<ExprAst> preds) {
  std::vector<ExprAst> plain, subqueries;
  for (auto& p : preds) (ContainsSubquery(p) ? subqueries : plain).push_back(std::move(p));
  KeepRowsWhere(st, rel, plain);
  for (const auto& p : subqueries) {
    auto rewritten = DecorrelatePredicate(st, rel, p, true);
    KeepRowsWhere(st, rel, {std::move(rewritten)});
  }
}

// Plans FROM with the WHERE conjuncts that `where` returns for the columns FROM provides.
Relation PlanFromWhere(PlannerState& st, const TableRefAst& from, const WhereConjuncts& where, bool remember_joins) {
  if (IsLateralJoin(from)) return PlanLateralJoin(st, from, where);
  if (!IsContiguousInnerJoinTree(from)) {
    Relation r = PlanSingleTableRef(st, from);
    std::vector<ExprAst> plain, subqueries;
    for (auto& p : where(r.columns)) (ContainsSubquery(p) ? subqueries : plain).push_back(std::move(p));
    r = FilterRelation(st, std::move(r), std::move(plain));
    ApplyConjuncts(st, r, std::move(subqueries));
    return r;
  }
  std::vector<Relation> leaves;
  std::vector<ExprAst> region_preds, leftover;
  CollectInnerRegion(st, from, leaves, region_preds);
  std::vector<ColumnRef> columns;
  for (const auto& leaf : leaves) columns.insert(columns.end(), leaf.columns.begin(), leaf.columns.end());
  for (auto& p : where(columns)) region_preds.push_back(std::move(p));
  if (remember_joins && std::ranges::none_of(region_preds, ContainsSubquery)) return PlanInnerJoins(st, std::move(leaves), std::move(region_preds));
  Relation r = PlanInnerRegion(st, std::move(leaves), std::move(region_preds), leftover);
  ApplyConjuncts(st, r, std::move(leftover));
  return r;
}

void PlannerState::CountSelect(Position pos) {
  if (++planned_selects <= kMaxPlannedSelects) return;
  Fail(pos, "the statement has more than " + std::to_string(kMaxPlannedSelects) + " SELECTs to plan; each use of a view, "
            "or of an alias for a subquery, repeats it, so store the result of an inner one in a temporary table");
}

Relation PlanFromWithPredicates(PlannerState& st, const TableRefAst& from, std::vector<ExprAst> preds) {
  const InfoSchemaHintsScope info_hints(st, from, preds);
  return PlanFromWhere(st, from, [&](const std::vector<ColumnRef>&) { return preds; });  // can be asked twice
}

Relation PlanFromClause(PlannerState& st, const TableRefAst* from) {
  if (!from) {
    Table dummy = MakeDummyOneRowTable();
    std::string phys = st.FreshCol("__one");
    Query q = st.session.FromTable(dummy).Select({Col("__one").Alias(phys)});
    return {std::move(q), {{"", "", "__one", "", phys, Type::Int64, false, true}}};  // no query can name it
  }
  return PlanSingleTableRef(st, *from);
}

// ============================================================================
// SELECT / GROUP BY / WINDOW / ORDER BY / SET OPS
// ============================================================================

// name.* where no table has this name: the struct column and its fields, as columns of a table.
static std::pair<const ColumnRef*, std::vector<ColumnRef>> FieldsOfStar(const ExprAst& star,
                                                                       const std::vector<ColumnRef>& cols) {
  const auto folded = detail::FoldAscii(star.qualifier);
  if (folded.empty() || std::ranges::find(cols, folded, &ColumnRef::folded_qualifier) != cols.end()) return {};
  if (std::ranges::none_of(cols, [&](const auto& c) { return !c.hidden && c.folded_name == folded; })) return {};
  const auto* column = ResolveColumn(cols, "", star.qualifier, star.pos);
  RequireReadable(*column, star.pos);
  if (column->type.id() != TypeId::kStruct)
    Fail(star.pos, star.qualifier + ".* needs a table or a struct, but the column '" + column->name + "' is " +
                       column->type.ToString(), ErrorCode::Type);
  std::vector<ColumnRef> fields;
  for (const auto& f : column->type.fields()) {
    auto name = detail::FoldAscii(f.name);
    // s.a and s."A" read the same field, so there is no way to name the other one.
    if (const auto same = std::ranges::find(fields, name, &ColumnRef::folded_name); same != fields.end())
      Fail(star.pos, star.qualifier + ".* is not supported for a struct with the fields '" + same->name + "' and '" + f.name +
                         "', which differ only in case", ErrorCode::NotImplemented);
    fields.push_back({column->name, folded, f.name, std::move(name), column->physical, f.type});
  }
  return {column, std::move(fields)};
}

std::vector<SelectItemAst> ExpandSelectStars(const std::vector<SelectItemAst>& items,
                                             const std::vector<ColumnRef>& cols) {
  std::vector<SelectItemAst> out;
  for (const auto& it : items) {
    if (it.expr.kind == ExprKind::Star) {
      const std::string fq = detail::FoldAscii(it.expr.qualifier);
      const auto [value, fields] = FieldsOfStar(it.expr, cols);
      size_t matched = 0;
      std::vector<bool> excluded(it.exclude.size()), replaced(it.replace.size());
      auto exclude = [&](const ColumnRef& c) {
        bool hit = false;
        for (size_t i = 0; i < it.exclude.size(); ++i) {
          const auto& e = it.exclude[i];
          if (detail::FoldAscii(e.text) != c.folded_name) continue;
          // A bare name reaches only what the star shows, a qualified one also the
          // columns that USING merged.
          if (e.qualifier.empty() ? c.hidden && fq.empty() : detail::FoldAscii(e.qualifier) != c.folded_qualifier)
            continue;
          excluded[i] = hit = true;
        }
        return hit;
      };
      // A column that USING merged goes when every column behind it does.
      auto merged_from_excluded = [&](const ColumnRef& c) {
        return !c.merged_from.empty() && std::ranges::all_of(c.merged_from, [&](const std::string& physical) {
          const auto source = std::ranges::find(cols, physical, &ColumnRef::physical);
          return source != cols.end() && exclude(*source);
        });
      };
      for (const auto& c : value ? fields : cols) {
        if (c.second_name || (!fq.empty() && c.folded_qualifier != fq)) continue;
        if (!c.hidden || !fq.empty()) ++matched;
        if (exclude(c) || merged_from_excluded(c)) continue;
        // alias.* keeps that input's own columns, including USING keys that the
        // unqualified star shows once as merged columns.
        if (c.hidden && fq.empty()) continue;
        SelectItemAst expanded;
        expanded.expr.kind = ExprKind::Column;
        expanded.expr.pos = it.expr.pos;
        expanded.expr.qualifier = c.qualifier;
        expanded.expr.text = c.name;
        expanded.expr.physical = c.physical;
        // A field has its name without an alias. An alias would stand for the field in the rest of the query.
        if (value) expanded.expr = FieldOf(*value, c.name, it.expr.pos);
        else expanded.alias = c.name;
        for (size_t i = 0; i < it.replace.size(); ++i) {
          if (detail::FoldAscii(it.replace[i]) != c.folded_name) continue;
          if (replaced[i])
            Fail(it.expr.args[i].pos, "column '" + it.replace[i] + "' in REPLACE names more than one column");
          replaced[i] = true;
          expanded.expr = it.expr.args[i];
          expanded.alias = it.replace[i];
        }
        if (c.unreadable && expanded.expr.physical == c.physical)
          Fail(it.expr.pos, c.unreadable->why + ". Name the columns to read, or leave this one out with EXCLUDE", c.unreadable->code);
        // Stop while expanding, not after the whole list is built, so a star over a wide input or
        // stars multiplied through nested views cannot allocate an unbounded SELECT list. Each level's
        // output feeds the next as input, so capping every expansion bounds the whole chain.
        if (out.size() >= sql_max_expanded_columns)
          Fail(it.expr.pos, "SELECT * expands to more than " + std::to_string(sql_max_expanded_columns) +
                                " columns; name the columns to read, or select from fewer or narrower inputs",
               ErrorCode::ResourceLimit);
        out.push_back(std::move(expanded));
      }
      if (matched == 0) {
        Fail(it.expr.pos, it.expr.qualifier.empty() ? "SELECT * with no visible columns"
                                                    : "unknown table qualifier in " + it.expr.qualifier + ".*");
      }
      for (size_t i = 0; i < excluded.size(); ++i) {
        if (!excluded[i]) Fail(it.exclude[i].pos, "no column '" + it.exclude[i].text + "' in EXCLUDE to remove");
      }
      for (size_t i = 0; i < replaced.size(); ++i) {
        if (!replaced[i]) Fail(it.expr.args[i].pos, "no column '" + it.replace[i] + "' in REPLACE to replace");
      }
    } else {
      out.push_back(it);
    }
  }
  return out;
}

namespace {

// Keeps the first use of each name and gives repeats the lowest free `_N` suffix.
// Every name the query wrote is reserved first, so `x, x, x_1` becomes `x, x_2, x_1`.
// Names compare without regard to ASCII case, as lookups do; display spelling is kept.
std::vector<std::string> UniqueOutputNames(std::vector<std::string> names) {
  std::unordered_set<std::string> taken;
  for (const auto& name : names) taken.insert(detail::FoldAscii(name));
  std::unordered_set<std::string> seen;
  for (auto& name : names) {
    if (seen.insert(detail::FoldAscii(name)).second) continue;
    for (size_t k = 1;; ++k) {
      std::string candidate = name + "_" + std::to_string(k);
      if (taken.insert(detail::FoldAscii(candidate)).second) {
        name = std::move(candidate);
        break;
      }
    }
  }
  return names;
}

// A key that was computed for PARTITION BY, and its column.
struct ComputedKey {
  const ExprAst* written;
  std::string physical;
};

// Adds the windows from `start` on to `rel`. Functions over the same partitions and order share a
// sort, whatever their frames are. So do totals of whole partitions, or of all rows, with functions
// that order them. Computed keys stay in `rel`, for other windows and for the output.
void ApplyWindowStages(PlannerState& st, Relation& rel, const std::vector<WindowBinding>& windows, std::vector<ComputedKey>& computed, size_t start = 0) {
  struct Function {
    const WindowBinding* binding;
    bool whole = false;  // Has no order of its own, and takes the whole partition in that of others.
  };
  using Functions = std::vector<Function>;
  std::vector<Functions> stages;
  for (size_t i = start; i < windows.size(); ++i) {
    const auto same = std::ranges::find_if(stages, [&](const auto& stage) {
      return SameWindowKeys(*stage.front().binding->spec, *windows[i].spec, &rel.columns);
    });
    if (same == stages.end()) stages.push_back({{&windows[i]}});
    else same->push_back({&windows[i]});
  }
  for (auto& totals : stages) {
    const auto& spec = *totals.front().binding->spec;
    if (!spec.order_by.empty()) continue;
    const auto ordered = std::ranges::find_if(stages, [&](const auto& stage) {
      return !stage.empty() && !stage.front().binding->spec->order_by.empty() &&
             std::ranges::equal(stage.front().binding->spec->partition_by, spec.partition_by, [&](const auto& a, const auto& b) {
               return AstStructurallyEqual(a, b, &rel.columns);
             });
    });
    if (ordered == stages.end()) continue;
    std::erase_if(totals, [&](const Function& function) {
      if (function.binding->spec->frame) return false;
      // A wide table can have a function for each column. So each is bound with the columns that it reads, and not with all.
      const auto plan = detail::BindWindow(detail::BindInput(ColumnsFor(rel.columns, function.binding->win_expr)), {}, {}, {function.binding->win_expr}).upstream;
      const auto& input = plan->upstream->schema;
      const auto& total = plan->window->functions[0];
      if (!detail::IgnoresOrder(input, total)) return false;
      // One that needs all rows on one thread would take the others along, and saves no sort.
      if (spec.partition_by.empty() && !detail::IsTotalOfSort(input, total)) return false;
      ordered->push_back({function.binding, true});
      return true;
    });
  }
  std::erase_if(stages, [](const auto& stage) { return stage.empty(); });
  for (const auto& stage : stages) {
    const auto& keys = *stage.front().binding->spec;
    std::vector<std::string> part_names;
    std::vector<SortKey> order_keys;
    std::vector<Expr> pre_proj;
    for (const auto& c : rel.columns) pre_proj.push_back(Col(c.physical));
    bool added_temp = false;

    std::vector<ColumnRef> kept;
    for (const auto& pe : keys.partition_by) {
      if (const auto known = std::ranges::find_if(computed, [&](const auto& key) { return AstStructurallyEqual(*key.written, pe, &rel.columns); });
          known != computed.end()) {
        part_names.push_back(known->physical);
        continue;
      }
      auto bv = BindExpr(st, pe, rel.columns);
      if (bv.is_untyped_null) bv = DefaultUntypedNull(st, std::move(bv), Type::Int32);
      if (detail::ExprAccess::Get(bv.expr).op == detail::Op::Column) {
        part_names.push_back(detail::ExprAccess::Get(bv.expr).name);
      } else {
        std::string tmp = st.FreshCol("__wp");
        computed.push_back({&pe, tmp});
        kept.push_back({"", "", tmp, tmp, tmp, bv.type, true, true, false, bv.whole});
        pre_proj.push_back(std::move(bv.expr).Alias(tmp));
        part_names.push_back(std::move(tmp));
        added_temp = true;
      }
    }
    std::optional<Type> order_type;
    for (const auto& oe : keys.order_by) {
      auto bv = BindExpr(st, oe.expr, rel.columns);
      if (bv.is_untyped_null) bv = DefaultUntypedNull(st, std::move(bv), Type::Int32);
      if (!order_type) order_type = bv.type;
      std::string col_name;
      if (detail::ExprAccess::Get(bv.expr).op == detail::Op::Column) {
        col_name = detail::ExprAccess::Get(bv.expr).name;
      } else {
        col_name = st.FreshCol("__wo");
        pre_proj.push_back(std::move(bv.expr).Alias(col_name));
        added_temp = true;
      }
      order_keys.push_back({std::move(col_name), oe.descending, oe.nulls_first});
    }
    if (added_temp) rel.query = rel.query.Select(std::move(pre_proj));
    rel.columns.insert(rel.columns.end(), kept.begin(), kept.end());

    // Without partitions one function that needs a single thread would keep the others there too.
    // Those of each kind get a window, which costs one more sort. A function that only runs on ranges
    // because the sort knows the totals is not worth that sort, nor the memory to take its results
    // through it. So it goes with the functions that need a single thread, if there are any. The same
    // goes for a total of all rows. The window on one thread comes last, because it holds all rows: a
    // sort after it would have to go to disk much sooner.
    enum Kind { Ranges, Totals, Serial };
    std::vector<Kind> kinds;
    for (const auto& function : stage) {
      if (function.whole || !part_names.empty() || stage.size() == 1) {
        kinds.push_back(function.whole ? Totals : Serial);
        continue;
      }
      const auto& binding = *function.binding;
      // Here too, only the columns that it reads.
      auto few = ColumnsFor(rel.columns, binding.win_expr);
      for (const auto& key : order_keys)
        if (std::ranges::find(few.fields, key.name, &Field::name) == few.fields.end())
          few.fields.push_back(*std::ranges::find(rel.query.schema().fields, key.name, &Field::name));
      const auto plan = detail::BindWindow(detail::BindInput(few), part_names, order_keys,
                                           {binding.win_expr}, BindWindowFrame(st, *binding.spec, rel.columns, order_type)).upstream;
      const auto runs = [&](bool totals) { return detail::RunsOnRanges(plan->upstream->schema, *plan->window, totals); };
      kinds.push_back(runs(false) ? Ranges : runs(true) ? Totals : Serial);
    }
    const bool all_run = std::ranges::find(kinds, Serial) == kinds.end();
    std::array<Functions, 2> parts;
    for (size_t i = 0; i < stage.size(); ++i)
      parts[kinds[i] == Ranges || (kinds[i] == Totals && all_run) ? 0 : 1].push_back(stage[i]);
    for (const auto& part : parts) {
      if (part.empty()) continue;
      std::vector<Functions> frames;
      for (const auto& function : part) {
        const auto same = std::ranges::find_if(frames, [&](const auto& frame) {
          return frame.front().whole == function.whole &&
                 SameWindowFrame(*frame.front().binding->spec, *function.binding->spec, &rel.columns);
        });
        if (same == frames.end()) frames.push_back({function});
        else same->push_back(function);
      }
      std::vector<detail::FramedExpressions> calls;
      for (const auto& frame : frames) {
        auto& call = calls.emplace_back();
        call.frame = frame.front().whole ? WindowFrame{WindowFrame::Unit::Range, std::nullopt, std::nullopt}
                                         : BindWindowFrame(st, *frame.front().binding->spec, rel.columns, order_type);
        for (const auto& function : frame) call.expressions.push_back(function.binding->win_expr);
      }
      rel.query = detail::QueryAccess::Window(rel.query, part_names, order_keys, std::move(calls));
      for (const auto& frame : frames)
        for (const auto& [binding, whole] : frame)
          rel.columns.push_back({"", "", binding->physical, detail::FoldAscii(binding->physical), binding->physical,
                                 binding->result_type, true, true, false, binding->whole});
    }
    if (added_temp) {
      std::vector<Expr> clean;
      for (const auto& c : rel.columns) clean.push_back(Col(c.physical));
      rel.query = rel.query.Select(std::move(clean));
    }
  }
}

// The columns that `from` fixes in every row of `rel`: a declared key adds every
// column of its table, and an inner join's equality adds the other column.
std::set<std::string> Reached(const Relation& rel, std::set<std::string> reached) {
  for (bool grew = true; grew;) {
    grew = false;
    for (const auto& [a, b] : rel.equal) {
      if (reached.count(a) != reached.count(b)) grew |= reached.insert(a).second | reached.insert(b).second;
    }
    for (const auto& dependency : rel.keys) {
      if (!std::ranges::all_of(dependency.key, [&](const auto& k) { return reached.count(k) != 0; })) continue;
      for (const auto& column : dependency.determined) grew |= reached.insert(column).second;
    }
  }
  return reached;
}

// Whether rows that agree on `reached` are one row: it holds a key no two rows of `rel` share.
bool OneRowPerGroup(const Relation& rel, const std::set<std::string>& reached) {
  return std::ranges::any_of(rel.keys, [&](const KeyDependency& dependency) {
    return dependency.unique && std::ranges::all_of(dependency.key, [&](const auto& k) { return reached.count(k) != 0; });
  });
}

// Whether the looked-up input still has nearly every row of its tables. One
// that a filter has cut down drops the rows that look for what is gone, and
// that is cheaper before the grouping than after. The estimate of the join's
// own output is not used: it takes a column's range for its count of distinct
// values, and so puts a join of order lines to their orders at a quarter of
// its size.
bool KeepsItsRows(const Relation& looked_up) {
  const auto stats = EstimateQueryStats(looked_up.query);
  return stats.rows >= 0.9 * stats.base_rows;
}

// Marks the GROUP BY keys to carry as one value per group instead of comparing
// them for every row. `rel` holds the declared primary keys of its tables and
// the columns its inner joins made equal: from a set of columns, a key adds every
// column of its table, and an equality adds the other column. A key is dropped
// only while the keys still kept reach it, so the kept keys split the rows
// exactly as the full list did.
//
// Two cost rules narrow that. A carried column costs one stored value per group
// in every thread; a compared key costs a lookup per row. Nothing is carried
// when the keys hold a key that is still unique in `rel`: each group is then
// one row, and there is no second row to save a lookup on. And a decimal stays
// a key: the value an aggregate keeps for one is several times wider than the
// key, and it took as long either way.
//
// A carried column must also come out exactly as the key would have. Grouping
// folds -0.0 into 0.0 and every NaN into one, and a key keeps its field's
// metadata; an aggregate does neither. So a floating-point or nested column,
// and one whose field has metadata, stays a key.
std::vector<bool> DeterminedColumns(const Relation& rel, const std::vector<std::string>& physical) {
  std::vector<bool> determined(physical.size(), false);
  if (rel.keys.empty() || physical.size() < 2) return determined;
  std::vector<bool> carriable(physical.size(), false);
  const auto& fields = rel.query.schema().fields;
  for (size_t i = 0; i < physical.size(); ++i) {
    const auto ref = std::ranges::find(rel.columns, physical[i], &ColumnRef::physical);
    if (physical[i].empty() || ref == rel.columns.end()) continue;
    const auto field = std::ranges::find(fields, ref->physical, &Field::name);
    carriable[i] = ref->type.id() != TypeId::Decimal128 && !ref->type.is_floating() && !ref->type.is_nested() &&
                   field != fields.end() && field->metadata.empty();
  }
  // The columns fixed by the kept keys other than `skip`.
  auto closure = [&](size_t skip) {
    std::set<std::string> kept;
    for (size_t i = 0; i < physical.size(); ++i)
      if (i != skip && !determined[i] && !physical[i].empty()) kept.insert(physical[i]);
    return Reached(rel, std::move(kept));
  };
  if (OneRowPerGroup(rel, closure(physical.size()))) return determined;
  // Later keys go first: a query lists the identifying column before what it describes.
  for (size_t i = physical.size(); i-- > 0;) {
    if (carriable[i]) determined[i] = closure(i).count(physical[i]) != 0;
  }
  return determined;
}

// The column of `rel` a GROUP BY key names, or null when the key is anything else.
const ColumnRef* GroupKeyColumn(const Relation& rel, const ExprAst& g) {
  if (g.kind != ExprKind::Column) return nullptr;
  if (g.physical.empty()) return ResolveColumn(rel.columns, g.qualifier, g.text, g.pos, true);
  const auto found = std::ranges::find(rel.columns, g.physical, &ColumnRef::physical);
  return found == rel.columns.end() ? nullptr : &*found;
}

std::vector<bool> DeterminedGroupKeys(const Relation& rel, const std::vector<ExprAst>& group_by) {
  std::vector<std::string> physical(group_by.size());
  for (size_t i = 0; i < group_by.size(); ++i) {
    if (const auto* ref = GroupKeyColumn(rel, group_by[i])) physical[i] = ref->physical;
  }
  return DeterminedColumns(rel, physical);
}

// An overflow in a key that nobody reads needs no error. Other checked
// operations must still run on every input, even for a key that HAVING
// discards. Floating-point keys also stay put: grouping canonicalizes zeros and
// NaNs, which need not survive evaluating the expression on a grouped value.
bool CanProjectGroupKey(const detail::BoundExpr& e, const std::map<size_t, size_t>& columns) {
  using detail::Op;
  switch (e.op) {
    case Op::Literal:
    case Op::TypedNull:
      return !e.type.is_floating() && !e.type.is_nested();
    case Op::Column:
      return e.type.integer_bits() && columns.contains(e.column);
    case Op::Cast:
      return e.type.integer_bits() && detail::IsNonThrowingScanExpr(e) && CanProjectGroupKey(*e.left, columns);
    case Op::Add:
    case Op::Subtract:
    case Op::Multiply:
    case Op::BitwiseAnd:
    case Op::BitwiseOr:
    case Op::BitwiseXor:
    case Op::ShiftRight:
      return e.type.integer_bits() && CanProjectGroupKey(*e.left, columns) && CanProjectGroupKey(*e.right, columns);
    default:
      return false;
  }
}

// The most values that a column can have, and the rows of the input. No number if nobody knows.
std::pair<std::optional<double>, double> MostValues(const Relation& rel, const std::string& name) {
  const auto& fields = rel.query.schema().fields;
  const auto stats = EstimateQueryStats(rel.query, std::span(&name, 1));
  const size_t column = std::ranges::find(fields, name, &Field::name) - fields.begin();
  return {column < stats.col_ndv.size() ? stats.col_ndv[column] : std::nullopt, stats.base_rows};
}

// Whether the only key, a column of whole numbers, has very many values: more than one for each `rows_each` rows. Nothing if
// nobody knows. With fewer, one set of the different (key, value) pairs is faster than to group by both first, and takes a
// fraction of the memory.
std::optional<bool> HasManyGroups(const Relation& rel, const GroupEnv& group, double rows_each) {
  if (group.keys.size() != 1) return {};
  const auto& key = group.keys.front();
  const auto* column = GroupKeyColumn(rel, *key.ast);
  if (!column || (key.type != Type::Int32 && key.type != Type::Int64)) return {};
  const auto [keys, rows] = MostValues(rel, column->physical);
  return keys ? std::optional(*keys * rows_each > rows) : std::nullopt;
}

// Whether the sets of DistinctParts are the fastest way for the only aggregate, a count(DISTINCT). Without a key they nearly
// always are. With very many keys each thread has a part of nearly every group, and to put these together takes longer than a
// step of its own.
bool PreferSingleStageDistinctCount(const Relation& rel, const GroupEnv& group) {
  using detail::Op;
  if (group.aggs.size() != 1 || group.keys.size() > 1) return false;
  const auto& count = detail::ExprAccess::Get(group.aggs.front().agg_expr).left;  // beneath Alias
  if (!count || count->op != Op::CountDistinct) return false;
  const auto type = detail::BindSelect(detail::BindInput(rel.query.schema()), {detail::ExprAccess::Make(*count->left)}).schema.fields.front().type;
  // Few values are possible, or the sets do not take them.
  if (type == Type::Boolean || (type.integer_bits() && type.integer_bits() <= 16) || type.is_nested()) return false;
  if (!group.keys.empty()) {
    const bool wide = type.id() == TypeId::Decimal128 && type.precision() > 18;
    // One set was up to twice as fast with up to a group for 64 rows, but for pairs that all differ on 64 threads. With a group
    // for 20 rows it can take twice as long.
    return !type.has_byte_offsets() && !wide && HasManyGroups(rel, group, 64) == false;
  }
  if (count->left->op != Op::Column) return true;
  // A grouping can use one bit per value for dense integers. Keep that plan when the column's range is smaller than the input
  // row count.
  const auto [values, rows] = MostValues(rel, count->left->name);
  return !values || *values >= rows;
}

// Compare only the keys that can split a group. Give bare columns their input
// names through the grouping so the original expressions can run unchanged in
// the projection, then restore every logical key under its planner alias.
Query GroupByKeys(const Query& input, std::vector<Expr> keys, std::vector<Expr> aggregates) {
  using detail::Op;
  if (keys.size() < 2) return input.GroupBy(std::move(keys), std::move(aggregates));
  // Bind against the input schema alone, so a column produced by an earlier
  // projection still has its own identity here.
  const auto bound = detail::BindSelect(detail::BindInput(input.schema()), keys);
  std::map<size_t, size_t> columns;
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto& key = *bound.values[i];
    if (key.op == Op::Column) columns.try_emplace(key.column, i);
  }
  if (columns.size() == keys.size()) return input.GroupBy(std::move(keys), std::move(aggregates));

  std::vector<Expr> compared, output;
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto& key = *bound.values[i];
    const auto& name = bound.schema.fields[i].name;
    if (key.op == Op::Column) {
      const auto& column = input.schema().fields[key.column].name;
      if (columns.at(key.column) == i) compared.push_back(Col(column));
      output.push_back(Col(column).Alias(name));
    } else if ((!compared.empty() || i + 1 < keys.size()) && CanProjectGroupKey(key, columns)) {
      // Keep one key even for a list of constants: no input means no groups.
      output.push_back(keys[i]);
    } else {
      compared.push_back(keys[i]);
      output.push_back(Col(name));
    }
  }
  if (compared.size() == keys.size()) return input.GroupBy(std::move(keys), std::move(aggregates));
  const auto key_count = compared.size();
  const auto grouped = input.GroupBy(std::move(compared), std::move(aggregates));
  const auto& fields = grouped.schema().fields;
  for (size_t i = key_count; i < fields.size(); ++i) output.push_back(Col(fields[i].name));
  return grouped.Select(std::move(output));
}

// Only exact, order-independent reductions on a plain column. Expressions
// (including FILTER), floating-point reductions and ANY_VALUE stay separate.
std::optional<SourceAggregate> IdentifyAggregate(const AggBinding& agg, const std::vector<ColumnRef>& columns) {
  using detail::Op;
  const auto& value = *detail::ExprAccess::Get(agg.agg_expr).left;  // beneath Alias
  if (value.op == Op::CountRows) return SourceAggregate{value.op, 0};
  if (value.op != Op::Sum && value.op != Op::Min && value.op != Op::Max && value.op != Op::Count)
    return std::nullopt;
  if (value.left->op != Op::Column || agg.result_type.is_floating()) return std::nullopt;
  const auto col = std::ranges::find(columns, value.left->name, &ColumnRef::physical);
  if (col == columns.end()) return std::nullopt;
  return SourceAggregate{value.op, col - columns.begin()};
}

// When each group identifies one preserved row, its aggregate inputs
// are exactly the matches for that row's join keys, or one all-null row.
// Several preserved rows may look up the same group of matches.
std::optional<Query> GroupBelowOuterJoin(const Relation& rel, const GroupEnv& group) {
  if (!rel.outer_join || group.aggs.empty()) return std::nullopt;
  const auto& join = *rel.outer_join;
  if (!SameQuery(rel.query, join.joined)) return std::nullopt;

  std::set<std::string> keys;
  std::vector<Expr> output;
  for (const auto& key : group.keys) {
    const auto* col = GroupKeyColumn(rel, *key.ast);
    if (!col || col->type.is_floating() || col->type.is_nested() ||
        std::ranges::find(join.preserved.columns, col->physical, &ColumnRef::physical) == join.preserved.columns.end())
      return std::nullopt;
    keys.insert(col->physical);
    output.push_back(Col(col->physical).Alias(key.physical));
  }
  if (!OneRowPerGroup(join.preserved, keys)) return std::nullopt;

  std::vector<Expr> aggregates;
  for (const auto& agg : group.aggs) {
    // Even keys with no preserved row will be reduced. A checked SUM
    // or an expression could fail on a row the join would have dropped.
    const auto id = IdentifyAggregate(agg, join.matches.columns);
    if (!id || id->first == detail::Op::Sum) return std::nullopt;
    aggregates.push_back(agg.agg_expr);
    Expr value = Col(agg.physical);
    if (agg.is_count) {
      const int64_t unmatched = id->first == detail::Op::CountRows ? 1 : 0;
      value = Coalesce({value, Lit(unmatched)});
    }
    output.push_back(value.Alias(agg.physical));
  }

  // Only replace a larger probe with a build of at most the original size.
  const double preserved = EstimateCardinality(join.preserved.query);
  if (EstimateCardinality(join.matches.query) <= preserved) return std::nullopt;
  std::vector<Expr> match_keys;
  for (const auto& name : join.match_keys) match_keys.push_back(Col(name));
  const auto grouped = join.matches.query.GroupBy(std::move(match_keys), std::move(aggregates));
  if (EstimateCardinality(grouped) > preserved) return std::nullopt;
  return join.preserved.query.Join(grouped, join.preserved_keys, join.match_keys, JoinType::Left)
      .Select(std::move(output));
}

// The lookup keeps only keys selected by a grouped IN. If those groups
// cover exactly the fact rows we need, join them directly to the lookup
// input before IN. Each key matches at most one row, and the inner join
// still rejects null and missing keys.
std::optional<Query> ReuseGroups(const KeyJoin& join, const std::set<std::string>& needed, const GroupEnv& group) {
  const auto& filter = join.dim.group_filter;
  const auto& rows = join.fact;
  if (!filter || !SameQuery(filter->after, join.dim.query) || !ReadsWholeSource(rows) ||
      join.on.size() != 1 || group.aggs.empty()) return std::nullopt;
  const auto& keys = *filter->keys;
  const auto& [fact_key, lookup_key] = join.on.front();
  if (filter->probe != lookup_key || keys.object != rows.source->object ||
      keys.column >= rows.columns.size() || rows.columns[keys.column].physical != fact_key) return std::nullopt;
  for (const auto& col : rows.columns) {
    if (col.physical != fact_key && needed.contains(col.physical)) return std::nullopt;
  }
  std::vector<Expr> out{Col(keys.key).Alias(fact_key)};
  for (const auto& agg : group.aggs) {
    const auto id = IdentifyAggregate(agg, rows.columns);
    if (!id) return std::nullopt;
    const auto value = keys.values.find(*id);
    if (value == keys.values.end()) return std::nullopt;
    out.push_back(Col(value->second).Alias(agg.physical));
  }
  return keys.groups.Select(std::move(out));
}

// A group that has already matched a unique row can fetch that row's
// descriptions again by key. Names on the two sides are planner aliases.
struct GroupLookup {
  Query groups, table;
  std::vector<std::string> group_keys, table_keys;
  std::map<std::string, std::string> payload;
};

// Keep the original joins before ranking so missing keys cannot take a
// place on the page. Column pruning drops the deferred fields from them.
std::optional<Query> FetchRankedGroups(PlannerState& st, const GroupLookup& lookup,
                                       const std::vector<Expr>& projection, std::vector<SortKey> order,
                                       uint64_t limit, uint64_t offset) {
  std::map<std::string, std::string> columns;
  for (const auto& expr : projection) {
    const auto& alias = detail::ExprAccess::Get(expr);
    // Moving even one checked expression past LIMIT can hide an error.
    if (alias.op != detail::Op::Alias || alias.left->op != detail::Op::Column) return std::nullopt;
    columns.emplace(alias.name, alias.left->name);
  }
  for (auto& key : order) key.name = columns.at(key.name);
  auto payload = lookup.payload;
  for (const auto& key : order) payload.erase(key.name);
  // The second scan has to read every key again. Require more distinct
  // variable-width columns saved than integer keys reread.
  std::set<std::string> deferred;
  for (const auto& [_, name] : columns) {
    if (auto field = payload.find(name); field != payload.end()) deferred.insert(field->second);
  }
  if (deferred.size() <= lookup.table_keys.size()) return std::nullopt;
  std::vector<Expr> output;
  for (const auto& field : lookup.groups.schema().fields) {
    const auto found = payload.find(field.name);
    output.push_back(found == payload.end() ? Col(field.name) : Col(found->second).Alias(field.name));
  }
  // Build on the page and restore its exact order, even across ties or
  // several ranked groups that refer to the same row.
  const auto rank = st.FreshCol("__rank");
  auto page = lookup.groups.Sort(std::move(order)).Limit(limit, offset).Window({}, {}, {RowNumber().Alias(rank)});
  return lookup.table.Join(page, lookup.table_keys, lookup.group_keys, JoinType::Inner)
      .Sort({{rank}}).Select(std::move(output));
}

// Whether something in the arguments of an aggregate can fail for a row, other than a number that becomes too large. Not
// asked of the plan of the grouping, where an aggregate such as count(DISTINCT x) has several steps.
bool ArgumentsCanFail(const std::vector<ColumnRef>& columns, const AggBinding& aggregate) {
  Schema schema;
  for (const auto& c : columns) schema.fields.push_back({c.physical, c.type, c.nullable, {}});
  const auto input = detail::BindInput(schema);
  const auto can_fail = [&](const auto& part) {
    if (!part) return false;
    const auto plan = detail::BindSelect(input, {detail::ExprAccess::Share(part)});
    return std::ranges::any_of(plan.values, [](const auto& value) { return detail::CanFailOnAnyRow(*value, detail::Overflow::Accepted); });
  };
  const auto& call = *detail::ExprAccess::Get(aggregate.agg_expr).left;  // beneath Alias
  return can_fail(call.left) || can_fail(call.right) || can_fail(call.otherwise) ||
         std::ranges::any_of(call.fields, [&](const auto& field) { return can_fail(field.second); });
}

// Groups below the joins that only look up what describes a group, and joins
// those tables to the groups afterwards. `SELECT c.id, c.name, sum(o.amount)
// FROM orders o JOIN customer c ON o.cust = c.id GROUP BY c.id, c.name` then
// groups `orders` by `cust` alone and looks each group's customer up once,
// where the plan as written looks one up for every order and carries the name
// through the grouping.
//
// A join can be taken out from under the grouping when each row of one input
// met at most one row of the other, by a key of it no two rows share, and:
//   - the aggregates read nothing from the looked-up input;
//   - the GROUP BY keys fix the columns the lookup is by, so every row of a
//     group finds the same row or none, and grouping by those columns and the
//     keys that are left splits the rows exactly as before;
//   - no key from the looked-up input is floating-point or nested: it now comes
//     out as stored, and grouping would have folded -0.0 into 0.0;
//   - nothing in the arguments of the aggregates can fail, as a cast of a text
//     can: the grouping now also computes them for rows that the join drops. A
//     product that becomes too large is an error there, although no row needs
//     it. Else sum(a * b) would have to group every row of the join.
// A group whose lookup finds nothing is dropped by the inner join, as its rows
// were before. Joins are taken out from the top while that holds.
//
// Two cost rules narrow it. A lookup in a table that a filter has cut down
// stays below the grouping, unless that filter already computed the
// groups. And nothing moves when the keys hold a key that is still unique:
// each group is then one row.
//
// The join order can put that filtered table below lookups of its own:
// lineitem JOIN (orders JOIN customer), with the IN on orders. Each of those
// lookups finds at most one row and drops the rows that find none, so they
// give the same rows after the groups are joined to the filtered table.
std::optional<Query> GroupBelowKeyJoins(PlannerState& st, const Relation& rel, const std::vector<ExprAst>& group_by,
                                        const GroupEnv& genv, uint64_t limit, std::optional<GroupLookup>& late) {
  if (st.inferred_params || !rel.key_join || group_by.empty()) return std::nullopt;
  std::vector<std::string> physical;
  for (const auto& g : group_by) {
    const auto* ref = GroupKeyColumn(rel, g);
    if (!ref) return std::nullopt;
    physical.push_back(ref->physical);
  }
  std::set<std::string> read;
  for (const auto& aggregate : genv.aggs) CollectColumns(detail::ExprAccess::Get(aggregate.agg_expr), read);
  std::set<std::string> needed(physical.begin(), physical.end());
  if (OneRowPerGroup(rel, Reached(rel, needed))) return std::nullopt;

  auto column = [](const Relation& r, const std::string& name) {
    const auto found = std::ranges::find(r.columns, name, &ColumnRef::physical);
    return found == r.columns.end() ? nullptr : &*found;
  };
  struct Lookup {
    const KeyJoin& join;
    const Query& table;
  };
  std::vector<Lookup> lookups;
  std::optional<KeyJoin> direct;  // from the grouped rows to a filtered table found below other lookups
  std::optional<Query> grouped;
  for (const Relation* rows = &rel; rows->key_join;) {
    const KeyJoin& join = *rows->key_join;
    if (!SameQuery(join.joined, rows->query)) break;
    if (std::ranges::any_of(read, [&](const auto& name) { return column(join.dim, name) != nullptr; })) break;
    const auto reached = Reached(*rows, needed);
    if (!std::ranges::all_of(join.on, [&](const auto& pair) { return reached.count(pair.first) != 0; })) break;
    if (std::ranges::any_of(needed, [&](const auto& name) {
          const auto* looked_up = column(join.dim, name);
          return looked_up && (looked_up->type.is_floating() || looked_up->type.is_nested());
        })) break;
    grouped = ReuseGroups(join, needed, genv);
    if (!grouped) {
      std::vector<Lookup> later;
      for (const Relation* table = &join.dim; !grouped && table->key_join;) {
        const KeyJoin& below = *table->key_join;
        if (!SameQuery(below.joined, table->query) || !KeepsItsRows(below.dim) ||
            !std::ranges::all_of(join.on, [&](const auto& pair) { return column(below.fact, pair.second) != nullptr; }))
          break;
        later.push_back({below, below.dim.query});
        table = &below.fact;
        direct.emplace(KeyJoin{join.fact, *table, join.on, join.joined});
        grouped = ReuseGroups(*direct, needed, genv);
      }
      if (grouped) {
        std::ranges::move(later, std::back_inserter(lookups));
        lookups.push_back({*direct, direct->dim.group_filter->before});
        std::erase_if(needed, [&](const auto& name) { return column(join.fact, name) == nullptr; });
        for (const auto& pair : join.on) needed.insert(pair.first);
        break;
      }
    }
    if (!grouped && !KeepsItsRows(join.dim)) break;
    std::erase_if(needed, [&](const auto& name) { return column(join.fact, name) == nullptr; });
    for (const auto& pair : join.on) needed.insert(pair.first);
    lookups.push_back({join, grouped ? join.dim.group_filter->before : join.dim.query});
    if (grouped) break;
    rows = &join.fact;
  }
  if (lookups.empty()) return std::nullopt;

  // Group the rows that are left by the columns still needed from them.
  const std::vector<std::string> keys(needed.begin(), needed.end());
  if (!grouped) {
    if (std::ranges::any_of(genv.aggs, [&](const auto& aggregate) { return ArgumentsCanFail(rel.columns, aggregate); })) return std::nullopt;
    const Relation& rows = lookups.back().join.fact;
    const auto determined = DeterminedColumns(rows, keys);
    std::vector<Expr> compared, values;
    for (size_t i = 0; i < keys.size(); ++i) {
      if (determined[i]) values.push_back(Col(keys[i]).AnyValue().Alias(keys[i]));
      else compared.push_back(Col(keys[i]));
    }
    for (const auto& aggregate : genv.aggs) values.push_back(aggregate.agg_expr);
    grouped = rows.query.GroupBy(std::move(compared), std::move(values));
  }
  std::vector<std::string> columns = keys;
  for (const auto& aggregate : genv.aggs) columns.push_back(aggregate.physical);

  // Look the tables up again, the innermost first: a later lookup can be by a column of an earlier one.
  for (size_t i = lookups.size(); i-- > 0;) {
    const auto& [join, lookup] = lookups[i];
    std::vector<Expr> left, right;
    std::vector<std::string> left_keys, right_keys;
    for (const auto& name : columns) left.push_back(Col(name));
    for (const auto& c : join.dim.columns) right.push_back(Col(c.physical));
    for (const auto& [ours, theirs] : join.on) {
      left_keys.push_back(st.FreshCol("__jk"));
      right_keys.push_back(st.FreshCol("__jk"));
      left.push_back(Col(ours).Alias(left_keys.back()));
      right.push_back(Col(theirs).Alias(right_keys.back()));
    }
    const Query groups = grouped->Select(std::move(left));
    const Query table = lookup.Select(std::move(right));
    // The smaller input is the one to build the join's table from.
    grouped = EstimateCardinality(groups) < EstimateCardinality(table)
                  ? table.Join(groups, right_keys, left_keys, JoinType::Inner)
                  : groups.Join(table, left_keys, right_keys, JoinType::Inner);
    for (const auto& c : join.dim.columns) columns.push_back(c.physical);
    std::vector<Expr> clean;
    for (const auto& name : columns) clean.push_back(Col(name));
    grouped = grouped->Select(std::move(clean));
  }
  std::vector<Expr> out;
  for (size_t i = 0; i < physical.size(); ++i) out.push_back(Col(physical[i]).Alias(genv.keys[i].physical));
  for (const auto& aggregate : genv.aggs) out.push_back(Col(aggregate.physical));
  auto result = grouped->Select(std::move(out));
  // As for late materialization of a scan, require a small page relative
  // to both inputs. If the groups are already very selective, a runtime
  // filter can spare the first lookup most of its payload reads.
  constexpr double page_ratio = 64;
  if (!limit) return result;
  const double group_rows = EstimateCardinality(result);
  if (group_rows < page_ratio * limit) return result;
  for (const auto& lookup : lookups) {
    const auto& dim = lookup.join.dim;
    if (!ReadsWholeSource(dim) || dim.keys.empty() || !dim.keys.front().unique || !FilteredScan(dim.query) ||
        dim.query.schema().metadata != result.schema().metadata) continue;
    const double rows = EstimateCardinality(dim.query);
    if (rows < page_ratio * limit || rows > page_ratio * group_rows) continue;
    GroupLookup candidate{result, dim.query, {}, dim.keys.front().key, {}};
    for (const auto& key : candidate.table_keys) {
      const auto it = std::ranges::find(physical, key);
      if (it == physical.end() || !genv.keys[it - physical.begin()].type.integer_bits()) break;
      candidate.group_keys.push_back(genv.keys[it - physical.begin()].physical);
    }
    if (candidate.group_keys.size() != candidate.table_keys.size()) continue;
    for (size_t i = 0; i < physical.size(); ++i) {
      const auto* c = column(dim, physical[i]);
      if (c && c->type.has_byte_offsets()) candidate.payload.emplace(genv.keys[i].physical, c->physical);
    }
    if (candidate.payload.size() > candidate.table_keys.size()) {
      late = std::move(candidate);
      break;
    }
  }
  return result;
}

bool ReadsOuter(const ExprAst& ast) {
  return ast.kind == ExprKind::Outer || std::ranges::any_of(ast.args, ReadsOuter);
}

bool HasColumnRef(const ExprAst& ast) {
  if (ast.kind == ExprKind::Column) return true;
  if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) return false;
  if (ast.kind == ExprKind::InSubquery) {
    return !ast.args.empty() && HasColumnRef(ast.args[0]);
  }
  if (ast.kind == ExprKind::Call && !ast.window && ContainsAggregate(ast)) return false;
  for (const auto& a : ast.args) {
    if (HasColumnRef(a)) return true;
  }
  if (ast.filter && HasColumnRef(*ast.filter)) return true;
  if (ast.window) {
    for (const auto& p : ast.window->partition_by) {
      if (HasColumnRef(p)) return true;
    }
    for (const auto& o : ast.window->order_by) {
      if (HasColumnRef(o.expr)) return true;
    }
  }
  return false;
}

// Subqueries can use different aliases, even for two reads of one table.
bool MatchScan(const Relation& a, const Relation& b, std::map<std::string, std::string>& names) {
  if (!a.source || !b.source || a.source->object != b.source->object || a.columns.size() != b.columns.size())
    return false;
  const auto* left = FilteredScan(a.query);
  const auto* right = FilteredScan(b.query);
  if (!left || !right || !std::ranges::equal(left->values, right->values, detail::BoundExprEqual) ||
      !std::ranges::equal(left->predicates, right->predicates, detail::BoundExprEqual)) return false;
  for (size_t i = 0; i < a.columns.size(); ++i) names.emplace(a.columns[i].physical, b.columns[i].physical);
  return true;
}

// Match the bound inputs, including every join key and scan predicate.
bool MatchKeyJoin(const KeyJoin& inner, const KeyJoin& outer, std::map<std::string, std::string>& names) {
  auto match_input = [&](const Relation& a, const Relation& b) {
    if (a.key_join && b.key_join) {
      return SameQuery(a.query, a.key_join->joined) && SameQuery(b.query, b.key_join->joined) &&
             MatchKeyJoin(*a.key_join, *b.key_join, names);
    }
    return MatchScan(a, b, names);
  };
  return match_input(inner.fact, outer.fact) && match_input(inner.dim, outer.dim) &&
         std::ranges::equal(inner.on, outer.on, [&](const auto& a, const auto& b) {
           return names.at(a.first) == b.first && names.at(a.second) == b.second;
         });
}

// An extra lookup can change the join order. Compare the leaves and
// equalities independently, declining ambiguous matches in self joins.
bool LookupLeaves(const Relation& rel, std::map<uint64_t, const Relation*>& leaves) {
  if (rel.key_join) {
    return SameQuery(rel.query, rel.key_join->joined) &&
           LookupLeaves(rel.key_join->fact, leaves) && LookupLeaves(rel.key_join->dim, leaves);
  }
  return rel.source && leaves.emplace(rel.source->object, &rel).second;
}

}  // namespace

std::optional<LookupInput> MatchLookupInput(const Relation& inner, const Relation& outer, const GroupEnv& group) {
  if (!outer.key_join || !SameQuery(outer.query, outer.key_join->joined)) return std::nullopt;
  LookupInput input;
  const auto& join = *outer.key_join;
  if (ReadsWholeSource(inner) && ReadsWholeSource(join.fact) &&
      inner.source->object == join.fact.source->object && inner.columns.size() == join.fact.columns.size()) {
    for (size_t i = 0; i < inner.columns.size(); ++i)
      input.names.emplace(inner.columns[i].physical, join.fact.columns[i].physical);
    for (const auto& pair : join.on) input.keys.insert(pair.first);
    return input;
  }

  // Reordered joins can present rows in a different order. Keep checked
  // sums, computed inputs and order-sensitive reductions on their own path.
  for (const auto& agg : group.aggs) {
    const auto id = IdentifyAggregate(agg, inner.columns);
    if (!id || id->first == detail::Op::Sum) return std::nullopt;
  }
  std::map<uint64_t, const Relation*> inside, outside;
  if (!LookupLeaves(inner, inside) || !LookupLeaves(outer, outside) || outside.size() != inside.size() + 1)
    return std::nullopt;
  for (const auto& [object, leaf] : inside) {
    auto found = outside.find(object);
    if (found == outside.end() || !MatchScan(*leaf, *found->second, input.names)) return std::nullopt;
    outside.erase(found);
  }

  const auto& extra = *outside.begin()->second;
  if (!FilteredScan(extra.query)) return std::nullopt;
  auto belongs_to_extra = [&](const std::string& name) {
    return std::ranges::find(extra.columns, name, &ColumnRef::physical) != extra.columns.end();
  };
  std::set<std::pair<std::string, std::string>> expected, actual;
  for (const auto& [a, b] : inner.equal)
    expected.insert(std::minmax(input.names.at(a), input.names.at(b)));
  std::set<std::string> lookup;
  for (const auto& [a, b] : outer.equal) {
    if (belongs_to_extra(a)) {
      lookup.insert(a);
      input.keys.insert(b);
    } else if (belongs_to_extra(b)) {
      lookup.insert(b);
      input.keys.insert(a);
    } else {
      actual.insert(std::minmax(a, b));
    }
  }
  if (expected != actual || !OneRowPerGroup(extra, lookup)) return std::nullopt;
  return input;
}

namespace {

// A grouped aggregate and a scalar aggregate over the same filtered
// lookup can consume one join. Keep both reductions intact, including
// their null handling and overflow checks. Avoid buffering a full lookup.
void ShareAggregateInput(Relation& inner, const Relation& outer) {
  if (!inner.key_join || !outer.key_join || !SameQuery(inner.query, inner.key_join->joined)) return;
  const auto& grouped = detail::QueryAccess::Data(outer.query);
  const auto& input = *outer.key_join;
  if (!grouped.StageShape().aggregate || grouped.left.get() != &detail::QueryAccess::Data(input.joined) ||
      KeepsItsRows(input.dim)) return;
  std::map<std::string, std::string> names;
  if (!MatchKeyJoin(*inner.key_join, input, names)) return;
  std::vector<Expr> columns;
  for (const auto& c : inner.columns) columns.push_back(Col(names.at(c.physical)).Alias(c.physical));
  inner.query = input.joined.Select(std::move(columns));
}

// Calls `f` for each expression that has a subquery, down to these and not inside them.
template <class F>
void ForEachSubquery(const ExprAst& ast, const F& f) {
  detail::CheckStack(ast.nesting);
  if (ast.subquery) f(ast);
  ForEachPart(ast, [&](const ExprAst& part) { ForEachSubquery(part, f); });
}

// With `into_subqueries`, the subqueries can read aggregates and computed group keys of this SELECT.
// Whether a clause that is planned after FROM and WHERE has a subquery.
bool HasSubqueryAfterWhere(const SelectAst& sel, const std::vector<OrderAst>& order_by) {
  const auto in = [](const ExprAst& ast) { return AnyPart(ast, [](const ExprAst& part) { return part.subquery != nullptr; }); };
  const auto in_any = [&](const auto& list) { return std::ranges::any_of(list, in); };
  bool in_window = false;
  for (const auto& window : sel.windows) ForEachPart(window.spec, [&](const ExprAst& part) { in_window = in_window || in(part); });
  return in_window || std::ranges::any_of(sel.items, in, &SelectItemAst::expr) || std::ranges::any_of(order_by, in, &OrderAst::expr) ||
         in_any(sel.distinct_on) || in_any(sel.group_by) || std::ranges::any_of(sel.grouping_sets, in_any) ||
         (sel.having && in(*sel.having)) || (sel.qualify && in(*sel.qualify));
}

enum class InfoSchemaCol : uint8_t { Catalog, Schema, Table };

bool IsEnumerableInfoSchemaRef(const PlannerState& st, const TableRefAst& ref) {
  if (ref.kind != TableRefKind::Table) return false;
  if (detail::FoldAscii(ref.schema) != "information_schema") return false;
  if (!ref.catalog.empty() &&
      detail::FoldAscii(ref.catalog) != detail::FoldAscii(st.catalog.main_catalog->default_catalog())) {
    return false;
  }
  const auto folded = detail::FoldAscii(ref.name);
  return folded == "schemata" || folded == "tables" || folded == "columns" || folded == "views";
}

std::optional<std::string> ExtractConstText(const PlannerState& st, const ExprAst& expr) {
  if (expr.kind == ExprKind::String) return expr.text;
  if (expr.kind == ExprKind::Param && expr.param_index >= 1 && expr.param_index <= st.params.size()) {
    const auto& p = st.params[expr.param_index - 1];
    if (!p.unknown && !p.is_null && p.type.is_text()) return p.text_val;
  }
  return std::nullopt;
}

bool IsNullLiteralOrParam(const PlannerState& st, const ExprAst& expr) {
  if (expr.kind == ExprKind::Null) return true;
  if (expr.kind == ExprKind::Param && expr.param_index >= 1 && expr.param_index <= st.params.size()) {
    const auto& p = st.params[expr.param_index - 1];
    return !p.unknown && p.is_null;
  }
  return false;
}

void IntersectCatalogHint(InformationSchemaHint& hint, std::vector<std::string> values) {
  if (hint.unsatisfiable) return;
  std::sort(values.begin(), values.end());
  values.erase(std::unique(values.begin(), values.end()), values.end());
  if (values.empty()) {
    hint.catalogs = std::vector<std::string>{};
    hint.unsatisfiable = true;
    return;
  }
  if (!hint.catalogs) {
    hint.catalogs = std::move(values);
    return;
  }
  std::vector<std::string> out;
  for (const auto& existing : *hint.catalogs) {
    if (std::ranges::binary_search(values, existing)) out.push_back(existing);
  }
  if (out.empty()) hint.unsatisfiable = true;
  hint.catalogs = std::move(out);
}

void IntersectExactStringHint(InformationSchemaHint& hint, std::optional<std::string>& slot,
                              const std::string& value) {
  if (hint.unsatisfiable) return;
  if (!slot) {
    slot = value;
  } else if (*slot != value) {
    hint.unsatisfiable = true;
  }
}

}  // namespace

InfoSchemaHintsScope::InfoSchemaHintsScope(PlannerState& st, const SelectAst& sel,
                                           const std::vector<OrderAst>& order_by,
                                           std::optional<uint64_t> limit, uint64_t offset)
    : st_(st) {
  if (!sel.from) return;
  std::vector<const ExprAst*> wcs;
  if (sel.where) SplitConjuncts(*sel.where, wcs);
  Init(*sel.from, wcs, &sel, &order_by, limit, offset);
}

InfoSchemaHintsScope::InfoSchemaHintsScope(PlannerState& st, const TableRefAst& from,
                                           const std::vector<ExprAst>& preds)
    : st_(st) {
  std::vector<const ExprAst*> wcs;
  for (const ExprAst& p : preds) SplitConjuncts(p, wcs);
  Init(from, wcs, nullptr, nullptr, std::nullopt, 0);
}

InfoSchemaHintsScope::~InfoSchemaHintsScope() {
  for (auto it = saved_.rbegin(); it != saved_.rend(); ++it) {
    if (it->second) st_.info_schema_hints.insert_or_assign(it->first, std::move(*it->second));
    else st_.info_schema_hints.erase(it->first);
  }
}

void InfoSchemaHintsScope::Init(const TableRefAst& from, const std::vector<const ExprAst*>& where_conjuncts,
                                const SelectAst* sel, const std::vector<OrderAst>* order_by,
                                std::optional<uint64_t> limit, uint64_t offset) {
  PlannerState& st = st_;
  if (st.inferring_types || st.catalog.only_listed || !st.allow_temp_in_view) return;
  struct Leaf {
    const TableRefAst* ref = nullptr;
    std::string folded_qual;
    bool is_info = false;
    bool visible = false;
    bool eligible = false;
    std::unordered_map<std::string, InfoSchemaCol> col_map;
  };
  std::vector<Leaf> leaves;
  bool any_info = false;
  {
    struct Frame {
      const TableRefAst* node;
      bool visible;
      bool eligible;
    };
    std::vector<Frame> stack;
    stack.push_back({&from, true, true});
    while (!stack.empty()) {
      const Frame frame = stack.back();
      stack.pop_back();
      const TableRefAst* node = frame.node;
      if (!node) continue;
      if (node->kind == TableRefKind::Join) {
        const bool left_semi_anti =
            node->join_type == JoinType::LeftSemi || node->join_type == JoinType::LeftAnti;
        const bool right_semi_anti =
            node->join_type == JoinType::RightSemi || node->join_type == JoinType::RightAnti;
        const bool merged_join = node->natural || !node->using_cols.empty();
        const bool left_vis = frame.visible && !right_semi_anti;
        const bool right_vis = frame.visible && !left_semi_anti;
        const bool left_elig = left_vis && frame.eligible && !merged_join &&
                               node->join_type != JoinType::Right && node->join_type != JoinType::Full;
        const bool right_elig = right_vis && frame.eligible && !merged_join && !node->asof &&
                                node->join_type != JoinType::Left && node->join_type != JoinType::Full;
        if (node->right) stack.push_back({node->right.get(), right_vis, right_elig});
        if (node->left) stack.push_back({node->left.get(), left_vis, left_elig});
        continue;
      }
      Leaf leaf;
      leaf.ref = node;
      leaf.folded_qual = detail::FoldAscii(node->alias.empty() ? node->name : node->alias);
      leaf.visible = frame.visible;
      leaf.eligible = frame.eligible && node->column_aliases.empty();
      if (IsEnumerableInfoSchemaRef(st, *node)) {
        leaf.is_info = true;
        any_info = true;
        if (detail::FoldAscii(node->name) == "schemata") {
          leaf.col_map = {{"catalog_name", InfoSchemaCol::Catalog}, {"schema_name", InfoSchemaCol::Schema}};
        } else {
          leaf.col_map = {{"table_catalog", InfoSchemaCol::Catalog},
                          {"table_schema", InfoSchemaCol::Schema},
                          {"table_name", InfoSchemaCol::Table}};
        }
      }
      leaves.push_back(std::move(leaf));
    }
  }
  if (!any_info) return;

  struct MatchedCol {
    size_t leaf_idx = 0;
    InfoSchemaCol col = InfoSchemaCol::Catalog;
  };
  auto match_col = [&](const ExprAst& expr) -> std::optional<MatchedCol> {
    if (expr.kind != ExprKind::Column) return std::nullopt;
    const auto fc = detail::FoldAscii(expr.text);
    size_t found = leaves.size();
    if (expr.qualifier.empty()) {
      if (leaves.size() != 1 || !leaves[0].visible || !leaves[0].is_info || !leaves[0].eligible) {
        return std::nullopt;
      }
      found = 0;
    } else {
      const auto fq = detail::FoldAscii(expr.qualifier);
      size_t hits = 0;
      for (size_t i = 0; i < leaves.size(); ++i) {
        if (leaves[i].visible && leaves[i].folded_qual == fq) {
          found = i;
          ++hits;
        }
      }
      if (hits != 1 || !leaves[found].is_info || !leaves[found].eligible) return std::nullopt;
    }
    const auto it = leaves[found].col_map.find(fc);
    if (it == leaves[found].col_map.end()) return std::nullopt;
    return MatchedCol{found, it->second};
  };

  std::vector<InformationSchemaHint> hints(leaves.size());
  bool all_where_exact = true;
  for (const ExprAst* c : where_conjuncts) {
    const ExprAst& conj = *c;
    bool exact = false;
    if (conj.kind == ExprKind::Binary && conj.text == "=" && conj.args.size() == 2) {
      const auto lhs = match_col(conj.args[0]);
      const auto rhs = match_col(conj.args[1]);
      const auto lhs_text = ExtractConstText(st, conj.args[0]);
      const auto rhs_text = ExtractConstText(st, conj.args[1]);
      const bool lhs_null = IsNullLiteralOrParam(st, conj.args[0]);
      const bool rhs_null = IsNullLiteralOrParam(st, conj.args[1]);
      auto apply_const = [&](const MatchedCol& mc, const std::string& val) {
        auto& h = hints[mc.leaf_idx];
        if (mc.col == InfoSchemaCol::Catalog) IntersectCatalogHint(h, {val});
        else if (mc.col == InfoSchemaCol::Schema) IntersectExactStringHint(h, h.schema, val);
        else IntersectExactStringHint(h, h.table, val);
      };
      if (lhs && rhs_text) {
        apply_const(*lhs, *rhs_text);
        exact = true;
      } else if (rhs && lhs_text) {
        apply_const(*rhs, *lhs_text);
        exact = true;
      } else if ((lhs && rhs_null) || (rhs && lhs_null)) {
        hints[(lhs ? *lhs : *rhs).leaf_idx].unsatisfiable = true;
        exact = true;
      }
    } else if (conj.kind == ExprKind::InList && !conj.flag && !conj.args.empty()) {
      if (const auto lhs = match_col(conj.args[0]); lhs && lhs->col == InfoSchemaCol::Catalog) {
        std::vector<std::string> vals;
        bool all_const = true;
        for (size_t i = 1; i < conj.args.size(); ++i) {
          if (IsNullLiteralOrParam(st, conj.args[i])) continue;
          auto t = ExtractConstText(st, conj.args[i]);
          if (!t) {
            all_const = false;
            break;
          }
          vals.push_back(std::move(*t));
        }
        if (all_const) {
          IntersectCatalogHint(hints[lhs->leaf_idx], std::move(vals));
          exact = true;
        }
      }
    }
    if (!exact) all_where_exact = false;
  }

  // Compute exact early-stop row cap for simple single-table LIMIT/OFFSET scans.
  if (sel && order_by && limit && leaves.size() == 1 && leaves[0].is_info && from.kind == TableRefKind::Table &&
      all_where_exact && order_by->empty() && !sel->distinct && sel->distinct_on.empty() &&
      sel->group_by.empty() && !sel->group_by_all && sel->grouping_sets.empty() &&
      !sel->having && !sel->qualify && sel->windows.empty() &&
      (*limit == 0 || *limit <= std::numeric_limits<uint64_t>::max() - offset)) {
    const bool simple_items = std::ranges::all_of(sel->items, [](const SelectItemAst& item) {
      return !ContainsAggregate(item.expr) && !ContainsWindow(item.expr) && !ContainsUnnest(item.expr) &&
             !AnyPart(item.expr, [](const ExprAst& part) { return part.subquery != nullptr; });
    });
    if (simple_items) {
      hints[0].max_rows = *limit == 0 ? 0 : offset + *limit;
    }
  }

  for (size_t i = 0; i < leaves.size(); ++i) {
    if (!leaves[i].is_info) continue;
    auto it = st.info_schema_hints.find(leaves[i].ref);
    saved_.push_back({leaves[i].ref, it == st.info_schema_hints.end() ? std::nullopt : std::optional(it->second)});
    st.info_schema_hints.insert_or_assign(leaves[i].ref, std::move(hints[i]));
  }
}

namespace {

Relation PlanSelectOnce(PlannerState& st, const SelectAst& sel, const std::vector<OrderAst>& order_by,
                        std::optional<uint64_t> limit, uint64_t offset, const Relation* aggregate_parent, DomainRows* rows,
                        bool into_subqueries) {
  PlannedSelect planned(st, sel);
  const InfoSchemaHintsScope info_hints(st, sel, order_by, limit, offset);
  const UnnestScope no_unnest(st, nullptr);
  st.CountSelect(sel.pos);
  RefuseHostCallsOutsideItems(st, sel);
  // 1. Plan FROM, with the WHERE conjuncts that have no subquery as far down in its joins as they can go.
  Relation rel = [&]() {
    auto where_conjuncts = [&](const std::vector<ColumnRef>& input) {
      const auto resolved = ResolveWhereAliases(sel, input);
      const ExprAst& where = resolved ? *resolved : *sel.where;
      RefuseHostCalls(st, where, "WHERE");
      std::vector<const ExprAst*> wcs;
      SplitConjuncts(where, wcs);
      std::vector<ExprAst> preds;
      for (const ExprAst* c : wcs) preds.push_back(*c);
      return preds;
    };
    if (sel.from && sel.where) return PlanFromWhere(st, *sel.from, where_conjuncts);
    Relation r = PlanFromClause(st, sel.from.get());
    if (sel.where) ApplyConjuncts(st, r, where_conjuncts(r.columns));
    return r;
  }();

  if (HasSubqueryAfterWhere(sel, order_by)) planned.from = rel.columns;
  RefuseHiddenAliases(st, sel, rel.columns);
  if (aggregate_parent && !st.inferred_params) ShareAggregateInput(rel, *aggregate_parent);

  // 2. Expand SELECT * / t.*
  auto items = ExpandSelectStars(sel.items, rel.columns);
  if (items.empty()) Fail(sel.pos, "SELECT list cannot be empty");
  // Name unaliased items from the original expressions, before aggregates, group keys and
  // subqueries are rewritten to internal columns.
  std::vector<std::string> raw_names;
  raw_names.reserve(items.size());
  for (const auto& it : items) {
    raw_names.push_back(OutputName(it, rel.columns));
  }

  // 2b. Resolve named WINDOW definitions and expand OVER w / OVER (w ...) references.
  std::vector<OrderAst> eff_order_by = ExpandOrderByAll(order_by, items.size());
  std::vector<ExprAst> eff_distinct_on = sel.distinct_on;
  std::optional<ExprAst> qualify_ast = sel.qualify;
  {
    std::unordered_map<std::string, WindowAst> named_windows;
    auto check_no_nested_window = [](const WindowAst& spec) {
      for (const auto& p : spec.partition_by) {
        if (ContainsWindow(p)) Fail(p.pos, "window functions are not allowed in window definitions");
      }
      for (const auto& o : spec.order_by) {
        if (ContainsWindow(o.expr)) Fail(o.expr.pos, "window functions are not allowed in window definitions");
      }
    };
    auto merge_window = [&](const WindowAst& spec) -> WindowAst {
      if (spec.ref_name.empty()) return spec;
      const auto key = detail::FoldAscii(spec.ref_name);
      const auto found = named_windows.find(key);
      if (found == named_windows.end()) {
        Fail(spec.pos, "window '" + spec.ref_name + "' does not exist");
      }
      const auto& base = found->second;
      if (!spec.partition_by.empty() && !base.partition_by.empty()) {
        Fail(spec.pos, "cannot override PARTITION BY clause of window '" + spec.ref_name + "'");
      }
      if (!spec.order_by.empty() && !base.order_by.empty()) {
        Fail(spec.pos, "cannot override ORDER BY clause of window '" + spec.ref_name + "'");
      }
      if (!spec.extends_ref) return base;
      if (base.frame) Fail(spec.pos, "cannot copy window '" + spec.ref_name + "' because it has a frame clause");
      WindowAst merged;
      merged.frame = spec.frame;
      merged.pos = spec.pos;
      merged.partition_by = !spec.partition_by.empty() ? spec.partition_by : base.partition_by;
      merged.order_by = !spec.order_by.empty() ? spec.order_by : base.order_by;
      return merged;
    };
    for (const auto& nw : sel.windows) {
      const auto key = detail::FoldAscii(nw.name);
      if (named_windows.count(key)) {
        Fail(nw.pos, "window '" + nw.name + "' is already defined");
      }
      check_no_nested_window(nw.spec);
      named_windows.emplace(key, merge_window(nw.spec));
    }
    auto resolve_window_refs = [&](auto& self, const ExprAst& ast) -> ExprAst {
      detail::CheckStack(ast.nesting);
      if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) return ast;
      if (ast.kind == ExprKind::InSubquery) {
        ExprAst out = ast;
        if (!out.args.empty()) out.args[0] = self(self, out.args[0]);
        return out;
      }
      ExprAst out = ast;
      for (size_t i = 0; i < out.args.size(); ++i) out.args[i] = self(self, out.args[i]);
      if (out.filter) out.filter = std::make_shared<ExprAst>(self(self, *out.filter));
      if (out.window) {
        out.window = std::make_shared<WindowAst>(merge_window(*out.window));
      }
      SetNesting(out);
      return out;
    };
    const auto resolve = [&](ExprAst& ast) {
      if (AnyPart(ast, [](const ExprAst& part) { return part.window != nullptr; })) ast = resolve_window_refs(resolve_window_refs, ast);
    };
    for (auto& it : items) resolve(it.expr);
    if (qualify_ast) resolve(*qualify_ast);
    for (auto& o : eff_order_by) resolve(o.expr);
    for (auto& d : eff_distinct_on) resolve(d);
  }

  // An item may name an earlier one, and an ORDER BY or DISTINCT ON expression any of them.
  // A bare name in those two clauses is matched to the output columns below.
  ResolveItemAliases(items, rel.columns);
  HostCalls host_calls(st, rel);
  if (host_calls.In(items)) {
    if (rows) {
      for (const auto& it : items) RefuseHostCalls(st, it.expr, "a correlated subquery");
    }
    // A plain LIMIT keeps as many rows below the calls as above them, and spares the others.
    const auto one_for_each_row = [](const SelectItemAst& it) {
      return !ContainsAggregate(it.expr) && !ContainsWindow(it.expr) && !ContainsUnnest(it.expr);
    };
    // LIMIT 0 stays above everything, because then nothing may run.
    if (limit && *limit && !offset && order_by.empty() && !sel.distinct && sel.distinct_on.empty() && sel.group_by.empty() &&
        !sel.group_by_all && sel.grouping_sets.empty() && !sel.having && !sel.qualify &&
        std::ranges::all_of(items, one_for_each_row)) {
      rel.query = rel.query.Limit(*limit);
      limit.reset();
    }
    host_calls.Take(items);
  }
  std::vector<bool> repeats;
  if (!eff_order_by.empty() || !eff_distinct_on.empty()) repeats = RepeatedOutputs(raw_names, items, rel.columns);
  for (auto& o : eff_order_by) {
    RequireOneOutput(o.expr, false, raw_names, repeats);
    if (o.expr.kind == ExprKind::Column) continue;
    o.expr = host_calls.OrderKey(std::move(o.expr), items);
  }
  for (auto& d : eff_distinct_on) {
    RequireOneOutput(d, true, raw_names, repeats);
    if (d.kind != ExprKind::Column) ResolveAliases(d, items, rel.columns);
  }

  // 2c. Resolve SELECT aliases in QUALIFY (input columns take precedence, as in DuckDB and GROUP BY).
  if (qualify_ast) {
    ResolveAliases(*qualify_ast, items, rel.columns);
    bool has_window = ContainsWindow(*qualify_ast);
    if (!has_window) {
      for (const auto& it : items) {
        if (ContainsWindow(it.expr)) { has_window = true; break; }
      }
    }
    if (!has_window) {
      for (const auto& o : eff_order_by) {
        if (ContainsWindow(o.expr)) { has_window = true; break; }
      }
    }
    if (!has_window) {
      for (const auto& d : eff_distinct_on) {
        if (ContainsWindow(d)) { has_window = true; break; }
      }
    }
    if (!has_window) {
      Fail(qualify_ast->pos, "at least one window function must appear in the SELECT, QUALIFY, or ORDER BY clause");
    }
    auto check_no_subquery_in_window = [](auto& self, const ExprAst& ast) -> void {
      if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) return;
      if (ast.kind == ExprKind::InSubquery) {
        if (!ast.args.empty()) self(self, ast.args[0]);
        return;
      }
      if (ast.kind == ExprKind::Call && ast.window) {
        bool has_sq = false;
        for (const auto& a : ast.args) has_sq = has_sq || ContainsSubquery(a);
        if (ast.filter) has_sq = has_sq || ContainsSubquery(*ast.filter);
        for (const auto& p : ast.window->partition_by) has_sq = has_sq || ContainsSubquery(p);
        for (const auto& o : ast.window->order_by) has_sq = has_sq || ContainsSubquery(o.expr);
        if (has_sq) {
          Fail(ast.pos, "subquery inside a window function is not supported with QUALIFY",
               ErrorCode::NotImplemented);
        }
      }
      for (const auto& a : ast.args) self(self, a);
      if (ast.filter) self(self, *ast.filter);
    };
    check_no_subquery_in_window(check_no_subquery_in_window, *qualify_ast);
    for (const auto& it : items) check_no_subquery_in_window(check_no_subquery_in_window, it.expr);
    for (const auto& o : eff_order_by) check_no_subquery_in_window(check_no_subquery_in_window, o.expr);
    for (const auto& d : eff_distinct_on) check_no_subquery_in_window(check_no_subquery_in_window, d);
  }
  // 3. Determine whether grouping/aggregation applies.
  std::vector<ExprAst> resolved_group_by;
  if (sel.group_by_all) {
    // A subquery that reads a column of these rows is a key like that column. One that reads their groups is not.
    const auto subquery_reads_row = [&](ExprAst expr) {
      // Inside of a subquery, `rel` also has columns of the query around it. They have one value for each group and make no
      // key, so NULL stands for them here. `rel.columns` stays whole, because the planner remembers what a FROM reads.
      if (rows) {
        (void)MapColumnsFurtherIn(expr, [&](const ExprAst& c) -> std::optional<ExprAst> {
          const auto& around = rows->domain.rel.columns;
          const auto found = std::ranges::find(around, c.physical, &ColumnRef::physical);
          if (found == around.end()) return std::nullopt;
          ExprAst null;
          null.kind = ExprKind::Null;
          null.pos = c.pos;
          return CastTo(std::move(null), found->type, c.pos);
        });
      }
      bool reads_row = false, groups = false;
      ForEachSubquery(expr, [&](const ExprAst& ast) {
        reads_row = reads_row || ReadsOuter(st, ast.subquery, rel.columns);
        (void)ReplaceOuterParts(st, ast.subquery, rel.columns, [&](const ExprAst& part, size_t) -> std::optional<ExprAst> {
          reads_row = true;  // further in, where ReadsOuter does not look
          groups = groups || IsAggregateCall(part) || IsGroupingCall(part);
          return std::nullopt;
        });
      });
      return reads_row && !groups;
    };
    const ExprAst* window = nullptr;
    std::set<std::string> key_columns;
    for (const auto& it : items) {
      if (ContainsAggregate(it.expr)) continue;
      if (!HasColumnRef(it.expr) && !ContainsUnnest(it.expr)) {
        if (!subquery_reads_row(it.expr)) continue;
        // It can still read a key of the other items.
        if (ContainsWindow(it.expr)) {
          window = &it.expr;
          continue;
        }
      }
      if (ContainsWindow(it.expr)) {
        Fail(it.expr.pos, "GROUP BY ALL cannot group on a window expression");
      }
      const ColumnRef* column = GroupKeyColumn(rel, it.expr);
      const bool there = column ? !key_columns.insert(column->physical).second
                                : std::ranges::any_of(resolved_group_by, [&](const ExprAst& key) { return AstStructurallyEqual(key, it.expr); });
      if (!there) resolved_group_by.push_back(it.expr);
    }
    if (window && resolved_group_by.empty()) Fail(window->pos, "GROUP BY ALL cannot group on a window expression");
  }
  const bool has_grouping_sets = !sel.grouping_sets.empty();
  bool has_agg = !sel.group_by.empty() || !resolved_group_by.empty() || has_grouping_sets || sel.having.has_value();
  if (!has_agg && qualify_ast && ContainsAggregate(*qualify_ast)) has_agg = true;
  if (!has_agg) {
    for (const auto& it : items) if (ContainsAggregate(it.expr)) { has_agg = true; break; }
  }
  if (!has_agg) {
    for (const auto& o : eff_order_by) if (ContainsAggregate(o.expr)) { has_agg = true; break; }
  }
  if (!has_agg) {
    for (const auto& d : eff_distinct_on) if (ContainsAggregate(d)) { has_agg = true; break; }
  }
  const auto each_subquery = [&](const auto& f) {
    for (const auto& it : items) ForEachSubquery(it.expr, f);
    if (sel.having) ForEachSubquery(*sel.having, f);
    if (qualify_ast) ForEachSubquery(*qualify_ast, f);
    for (const auto& o : eff_order_by) ForEachSubquery(o.expr, f);
    for (const auto& d : eff_distinct_on) ForEachSubquery(d, f);
  };
  // An aggregate of this SELECT can stand in a subquery alone, and makes groups all the same.
  if (into_subqueries && !has_agg)
    each_subquery([&](const ExprAst& ast) {
      (void)ReplaceOuterParts(st, ast.subquery, rel.columns, [&](const ExprAst& part, size_t) -> std::optional<ExprAst> {
        has_agg = has_agg || IsAggregateCall(part);
        return std::nullopt;
      });
    });
  if (has_agg) host_calls.RefuseConstant();

  // Helper to resolve GROUP BY positional integers & SELECT alias references (TPC-H Q15!).
  auto resolve_select_alias = [&](const ExprAst& g) -> std::optional<ExprAst> {
    if (g.kind == ExprKind::Column && g.qualifier.empty() && g.physical.empty()) {
      // Input columns take precedence; otherwise resolve unambiguous SELECT alias.
      if (!ResolveColumn(rel.columns, "", g.text, g.pos, true)) {
        if (const ExprAst* alias = FindAlias(items, g, rel.columns)) return *alias;
      }
    }
    return std::nullopt;
  };
  auto resolve_gb_expr = [&](const ExprAst& g) -> ExprAst {
    if (g.kind == ExprKind::Number && !g.flag) {
      const int64_t idx = ParseSqlInt64(g.text, g.pos);
      if (idx < 1 || static_cast<uint64_t>(idx) > items.size()) {
        Fail(g.pos, "GROUP BY position " + std::to_string(idx) + " is out of range");
      }
      const auto& target = items[static_cast<size_t>(idx - 1)].expr;
      if (ContainsAggregate(target) || ContainsWindow(target)) {
        // One of the query around has the same value in each row here. Then that query is planned again, and passes it on.
        if (!st.outer_scopes.empty()) RefuseOuterAggregates(st, target, rel.columns);
        Fail(g.pos, "GROUP BY cannot reference an aggregate or window expression");
      }
      return target;
    }
    if (auto aliased = resolve_select_alias(g)) {
      RefuseHostCalls(st, *aliased, "GROUP BY");
      return *aliased;
    }
    return host_calls.GroupKey(g, items);
  };
  auto find_key_index = [](const std::vector<ExprAst>& keys, const std::vector<ColumnRef>& scope,
                           const ExprAst& expr) -> std::optional<size_t> {
    for (size_t i = 0; i < keys.size(); ++i) {
      if (AstStructurallyEqual(expr, keys[i], &scope)) return i;
    }
    return std::nullopt;
  };

  std::vector<std::vector<size_t>> grouping_set_key_indices;
  if (has_agg && !sel.group_by_all && !has_grouping_sets) {
    for (const auto& g : sel.group_by) {
      resolved_group_by.push_back(resolve_gb_expr(g));
    }
  } else if (has_grouping_sets) {
    grouping_set_key_indices.reserve(sel.grouping_sets.size());
    for (const auto& raw_set : sel.grouping_sets) {
      std::vector<size_t> indices;
      indices.reserve(raw_set.size());
      for (const auto& raw_g : raw_set) {
        ExprAst g = resolve_gb_expr(raw_g);
        if (ContainsSubquery(g)) {
          Fail(g.pos, "subqueries in grouping sets are not supported", ErrorCode::NotImplemented);
        }
        if (auto found = find_key_index(resolved_group_by, rel.columns, g)) {
          indices.push_back(*found);
        } else {
          indices.push_back(resolved_group_by.size());
          resolved_group_by.push_back(std::move(g));
        }
      }
      grouping_set_key_indices.push_back(std::move(indices));
    }
  }

  if (rows) {
    for (auto& g : resolved_group_by) {
      // It has one value for all rows of a group here, like a constant.
      if (g.kind == ExprKind::Outer) {
        const auto pos = g.pos;
        g = {};
        g.kind = ExprKind::Boolean;
        g.pos = pos;
      }
      if (ReadsOuter(g)) {
        Fail(g.pos, "a correlated subquery cannot read the outer query in GROUP BY", ErrorCode::NotImplemented);
      }
    }
  }

  // 4. Grouping & HAVING stage
  GroupEnv genv;
  std::shared_ptr<const GroupedKeys> grouped_keys;
  std::optional<GroupLookup> late_lookup;
  struct GroupingCallBinding {
    std::vector<ExprAst> asts;
    std::string physical;
    std::vector<size_t> key_indices;
  };
  std::vector<GroupingCallBinding> grouping_calls;
  if (has_agg) {
    // A column that is written twice is one key. A subquery that reads it could not tell two of one name apart.
    if (!has_grouping_sets) {
      std::set<std::string> seen;
      std::erase_if(resolved_group_by, [&](const ExprAst& key) {
        const auto* column = GroupKeyColumn(rel, key);
        return column && !seen.insert(column->physical).second;
      });
    }
    // Decorrelate subqueries in GROUP BY keys before grouping, and replace matching
    // SELECT / HAVING / ORDER BY expressions (such as GROUP BY 1 or GROUP BY alias)
    // with the rewritten key so post-aggregate matching still finds them.
    std::optional<ExprAst> having_ast = sel.having;
    if (having_ast) {
      ResolveHavingAliases(*having_ast, items, rel.columns, resolved_group_by);
      RefuseHostCalls(st, *having_ast, "HAVING");
    }
    auto replace_subexpr = [&](auto& self, ExprAst& ast, const ExprAst& from, const ExprAst& to) -> void {
      if (AstStructurallyEqual(ast, from, &rel.columns)) {
        ast = to;
        return;
      }
      if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) return;
      for (auto& a : ast.args) self(self, a, from, to);
      if (ast.filter && ContainsSubquery(*ast.filter)) self(self, OwnFilter(ast), from, to);
      if (ast.window && ContainsSubquery(ast)) {
        ast.window = std::make_shared<WindowAst>(*ast.window);
        for (auto& p : ast.window->partition_by) self(self, p, from, to);
        for (auto& o : ast.window->order_by) self(self, o.expr, from, to);
      }
    };
    for (auto& g : resolved_group_by) {
      if (!ContainsSubquery(g)) continue;
      ExprAst orig = g;
      g = DecorrelateScalarSubqueries(st, rel, g);
      for (auto& it : items) replace_subexpr(replace_subexpr, it.expr, orig, g);
      if (having_ast) replace_subexpr(replace_subexpr, *having_ast, orig, g);
      if (qualify_ast) replace_subexpr(replace_subexpr, *qualify_ast, orig, g);
      for (auto& o : eff_order_by) replace_subexpr(replace_subexpr, o.expr, orig, g);
      for (auto& d : eff_distinct_on) replace_subexpr(replace_subexpr, d, orig, g);
    }

    // Bind GROUP BY key expressions and project them to fresh physical key columns.
    std::vector<Expr> gb_keys;
    std::vector<Expr> gs_key_exprs;
    std::vector<std::string> gs_key_phys;
    std::vector<Type> gs_key_types;
    gb_keys.reserve(resolved_group_by.size());
    std::vector<ColumnRef> post_cols;
    // A key that the other keys determine, by a declared primary key, cannot
    // split a group. It is carried as one value per group instead of compared
    // for every row.
    std::vector<Expr> carried;
    const auto determined = has_grouping_sets ? std::vector<bool>(resolved_group_by.size(), false)
                                              : DeterminedGroupKeys(rel, resolved_group_by);
    std::vector<UnnestCall> unnest_calls;
    for (size_t i = 0; i < resolved_group_by.size(); ++i) {
      auto kb = [&] {
        const UnnestScope scope(st, &unnest_calls);
        return BindExpr(st, resolved_group_by[i], rel.columns);
      }();
      const bool key_untyped = kb.is_untyped_null;
      std::vector<size_t> key_untyped_params;
      if (key_untyped) CollectUntypedParams(kb, key_untyped_params);
      if (kb.is_untyped_null) kb = DefaultUntypedNull(st, std::move(kb), Type::Int32);
      std::string kphys = st.FreshCol("__gk");
      if (has_grouping_sets) {
        gs_key_exprs.push_back(std::move(kb.expr));
        gs_key_phys.push_back(kphys);
        gs_key_types.push_back(kb.type);
      } else if (determined[i]) {
        carried.push_back(std::move(kb.expr).AnyValue().Alias(kphys));
      } else {
        gb_keys.push_back(std::move(kb.expr).Alias(kphys));
      }
      genv.keys.push_back({&resolved_group_by[i], kphys, kb.type, key_untyped, key_untyped_params, kb.whole});
      // Preserve qualifier/name if the group key was a bare column so post-agg refs still work.
      std::string q, n = kphys;
      if (const auto* orig = GroupKeyColumn(rel, resolved_group_by[i])) {
        q = orig->qualifier;
        n = orig->name;
      }
      post_cols.push_back({q, detail::FoldAscii(q), n, detail::FoldAscii(n), kphys, kb.type, true, false,
                           key_untyped, kb.whole, std::move(key_untyped_params)});
    }

    ApplyUnnestCalls(rel, std::move(unnest_calls), rows);

    // Each row of a domain has groups of its own. Its keys determine its other columns.
    if (rows) {
      for (const auto& c : rows->domain.rel.columns) {
        const bool key = std::ranges::find(rows->keys, c.physical) != rows->keys.end();
        (key ? gb_keys : carried).push_back(key ? Col(c.physical) : Col(c.physical).AnyValue().Alias(c.physical));
        post_cols.push_back(c);
      }
    }

    // Decorrelate subqueries inside aggregate arguments or FILTER clauses before grouping. An alias brings copies of an
    // item into other clauses. They stay equal, so that the aggregate and the calls above it are computed once.
    struct Decorrelated { ExprAst before, after; };
    std::unordered_multimap<std::string, Decorrelated> decorrelated;  // by the signature before
    const auto decorrelate = [&](const ExprAst& ast) {
      auto signature = AstSignature(ast);
      const auto [first, last] = decorrelated.equal_range(signature);
      for (auto known = first; known != last; ++known)
        if (AstStructurallyEqual(known->second.before, ast)) return known->second.after;
      return decorrelated.emplace(std::move(signature), Decorrelated{ast, DecorrelateScalarSubqueries(st, rel, ast)})->second.after;
    };
    auto decorrelate_agg_args = [&](auto& self, ExprAst& ast) -> void {
      detail::CheckStack(ast.nesting);
      if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) return;
      if (IsAggregateCall(ast)) {
        for (auto& a : ast.args) {
          if (ContainsSubquery(a)) a = decorrelate(a);
        }
        if (ast.filter && ContainsSubquery(*ast.filter)) {
          ast.filter = std::make_shared<ExprAst>(decorrelate(*ast.filter));
        }
        return;
      }
      for (auto& a : ast.args) self(self, a);
      if (ast.filter && ContainsSubquery(*ast.filter)) self(self, OwnFilter(ast));
      if (ast.window && ContainsSubquery(ast)) {
        ast.window = std::make_shared<WindowAst>(*ast.window);
        for (auto& p : ast.window->partition_by) self(self, p);
        for (auto& o : ast.window->order_by) self(self, o.expr);
      }
    };
    for (auto& it : items) decorrelate_agg_args(decorrelate_agg_args, it.expr);
    if (having_ast) decorrelate_agg_args(decorrelate_agg_args, *having_ast);
    if (qualify_ast) decorrelate_agg_args(decorrelate_agg_args, *qualify_ast);
    for (auto& o : eff_order_by) decorrelate_agg_args(decorrelate_agg_args, o.expr);
    for (auto& d : eff_distinct_on) decorrelate_agg_args(decorrelate_agg_args, d);
    // Collect pure aggregates from SELECT, HAVING, and ORDER BY (without binding scalar subqueries yet).
    genv.active = true;
    genv.collect_aggs = true;
    auto collect_from = [&](auto& self, const ExprAst& ast) -> void {
      if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) {
        return;
      }
      if (ast.kind == ExprKind::Call && !ast.window) {
        if (IsAggregateCall(ast)) {
          (void)BindExpr(st, ast, rel.columns, &genv);
          return;
        }
      }
      for (const auto& a : ast.args) self(self, a);
      if (ast.filter) self(self, *ast.filter);
      if (ast.window) {
        for (const auto& p : ast.window->partition_by) self(self, p);
        for (const auto& o : ast.window->order_by) self(self, o.expr);
      }
    };
    for (const auto& it : items) collect_from(collect_from, it.expr);
    if (having_ast) collect_from(collect_from, *having_ast);
    if (qualify_ast) collect_from(collect_from, *qualify_ast);
    for (const auto& o : eff_order_by) collect_from(collect_from, o.expr);
    for (const auto& d : eff_distinct_on) collect_from(collect_from, d);
    if (into_subqueries)
      each_subquery([&](const ExprAst& ast) {
        (void)ReplaceOuterParts(st, ast.subquery, rel.columns, [&](const ExprAst& part, size_t) -> std::optional<ExprAst> {
          if (IsAggregateCall(part)) (void)BindExpr(st, part, rel.columns, &genv);
          return std::nullopt;
        });
      });

    // Collect GROUPING(...) calls when grouping sets are present.
    if (has_grouping_sets) {
      auto collect_grouping = [&](auto& self, const ExprAst& ast) -> void {
        detail::CheckStack(ast.nesting);
        if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) return;
        if (ast.kind == ExprKind::Call && !ast.window) {
          const auto fn = detail::FoldAscii(ast.text);
          if (IsAggregateCall(ast)) {
            return;
          }
          if (fn == "grouping") {
            if (ast.flag) Fail(ast.pos, "GROUPING() does not support DISTINCT");
            if (ast.filter) Fail(ast.pos, "GROUPING() does not support FILTER");
            if (ast.args.size() > 63) Fail(ast.pos, "GROUPING() supports at most 63 arguments");
            for (const auto& existing : grouping_calls) {
              for (const auto& ex_ast : existing.asts) {
                if (AstStructurallyEqual(ex_ast, ast)) return;
              }
            }
            std::vector<size_t> key_indices;
            if (ast.args.empty()) {
              if (resolved_group_by.empty()) Fail(ast.pos, "GROUPING() requires at least one grouping column");
              if (resolved_group_by.size() > 63) Fail(ast.pos, "GROUPING() supports at most 63 grouping keys");
              key_indices.reserve(resolved_group_by.size());
              for (size_t i = 0; i < resolved_group_by.size(); ++i) key_indices.push_back(i);
            } else {
              key_indices.reserve(ast.args.size());
              for (const auto& arg : ast.args) {
                ExprAst resolved = resolve_select_alias(arg).value_or(arg);
                auto idx = find_key_index(resolved_group_by, rel.columns, resolved);
                if (!idx) {
                  if (!st.outer_scopes.empty()) RefuseOuterAggregate(st, ast, rel.columns);
                  Fail(arg.pos, "GROUPING() argument must appear in GROUP BY");
                }
                key_indices.push_back(*idx);
              }
            }
            for (auto& existing : grouping_calls) {
              if (existing.key_indices == key_indices) {
                existing.asts.push_back(ast);
                return;
              }
            }
            std::string gphys = st.FreshCol("__grp");
            grouping_calls.push_back({{ast}, gphys, std::move(key_indices)});
            post_cols.push_back({"", "", gphys, detail::FoldAscii(gphys), gphys, Type::Int64, false, true});
            return;
          }
        }
        for (const auto& a : ast.args) self(self, a);
        if (ast.filter) self(self, *ast.filter);
        if (ast.window) {
          for (const auto& p : ast.window->partition_by) self(self, p);
          for (const auto& o : ast.window->order_by) self(self, o.expr);
        }
      };
      for (const auto& it : items) collect_grouping(collect_grouping, it.expr);
      if (having_ast) collect_grouping(collect_grouping, *having_ast);
      if (qualify_ast) collect_grouping(collect_grouping, *qualify_ast);
      for (const auto& o : eff_order_by) collect_grouping(collect_grouping, o.expr);
      for (const auto& d : eff_distinct_on) collect_grouping(collect_grouping, d);
      if (into_subqueries)
        each_subquery([&](const ExprAst& ast) {
          (void)ReplaceOuterParts(st, ast.subquery, rel.columns, [&](const ExprAst& part, size_t) -> std::optional<ExprAst> {
            if (IsGroupingCall(part)) collect_grouping(collect_grouping, part);
            return std::nullopt;
          });
        });
    }

    std::optional<size_t> source_key;
    if (!st.inferred_params && !rows && ReadsWholeSource(rel) && !has_grouping_sets && genv.keys.size() == 1 &&
        items.size() == 1 && sel.having && !ContainsSubquery(*sel.having) && !sel.qualify &&
        !sel.distinct && sel.distinct_on.empty() && order_by.empty() && !limit && !offset) {
      if (const auto* key = GroupKeyColumn(rel, resolved_group_by.front()); key && !key->type.is_floating())
        source_key = key - rel.columns.data();
    }

    // Execute GroupBy (keyed), Select (global), or UnionAll of per-set groupings (GROUPING SETS).
    std::vector<Expr> gb_aggs = std::move(carried);
    gb_aggs.reserve(gb_aggs.size() + genv.aggs.size());
    for (const auto& a : genv.aggs) {
      gb_aggs.push_back(a.agg_expr);
      post_cols.push_back({"", "", a.physical, detail::FoldAscii(a.physical), a.physical, a.result_type, !a.is_count,
                           true, a.untyped_null, a.whole, a.untyped_params});
    }
    const bool calls_host = std::ranges::any_of(genv.aggs, &AggBinding::host);
    if (rows && resolved_group_by.empty()) RefuseCorrelated(genv);
    const bool has_distinct_agg = std::any_of(gb_aggs.begin(), gb_aggs.end(), [](const Expr& e) {
      const auto is_distinct = [](detail::Op op) {
        return op == detail::Op::CountDistinct || op == detail::Op::SumDistinct || op == detail::Op::AvgDistinct;
      };
      const auto& n = detail::ExprAccess::Get(e);
      return is_distinct(n.op) || (n.left && is_distinct(n.left->op));
    });
    if (has_grouping_sets) {
      // Group once per grouping set and UnionAll the results with typed NULLs for omitted keys
      // and Int64 bitmasks for GROUPING(...) calls.
      const bool need_dummy = resolved_group_by.empty() && gb_aggs.empty() && grouping_calls.empty();
      const std::string dummy_cnt = need_dummy ? st.FreshCol("__gcnt") : "";
      if (need_dummy) {
        post_cols.push_back({"", "", dummy_cnt, detail::FoldAscii(dummy_cnt), dummy_cnt, Type::Int64, false, true});
      }
      std::vector<Query> branches;
      for (size_t s = 0; s < grouping_set_key_indices.size(); ++s) {
        std::vector<bool> in_set(resolved_group_by.size(), false);
        for (size_t idx : grouping_set_key_indices[s]) in_set[idx] = true;
        std::vector<Expr> set_keys;
        for (size_t i = 0; i < resolved_group_by.size(); ++i) {
          if (in_set[i]) set_keys.push_back(gs_key_exprs[i].Alias(gs_key_phys[i]));
        }
        std::vector<Expr> set_aggs = gb_aggs;
        Query branch = rel.query;
        if (set_keys.empty() && !has_distinct_agg) {
          if (set_aggs.empty()) {
            set_aggs.push_back(CountRows().Alias(need_dummy ? dummy_cnt : st.FreshCol("__gcnt")));
          }
          branch = branch.Select(std::move(set_aggs));
        } else {
          branch = branch.GroupBy(std::move(set_keys), std::move(set_aggs));
        }
        std::vector<Expr> proj;
        proj.reserve(resolved_group_by.size() + genv.aggs.size() + grouping_calls.size() + (need_dummy ? 1 : 0));
        for (size_t i = 0; i < resolved_group_by.size(); ++i) {
          if (in_set[i]) proj.push_back(Col(gs_key_phys[i]));
          else proj.push_back(LitNull(gs_key_types[i]).Alias(gs_key_phys[i]));
        }
        for (const auto& a : genv.aggs) proj.push_back(Col(a.physical));
        for (const auto& gc : grouping_calls) {
          int64_t mask = 0;
          for (size_t idx : gc.key_indices) mask = (mask << 1) | (in_set[idx] ? 0 : 1);
          proj.push_back(Lit(mask).Alias(gc.physical));
        }
        if (need_dummy) proj.push_back(Col(dummy_cnt));
        branches.push_back(branch.Select(std::move(proj)));
      }
      rel.query = detail::UnionAllInOrder(branches);
    } else if (auto below = rows || calls_host ? std::nullopt : GroupBelowOuterJoin(rel, genv)) {
      rel.query = std::move(*below);
    } else if (auto below = rows || calls_host ? std::nullopt : GroupBelowKeyJoins(st, rel, resolved_group_by, genv,
                                               order_by.empty() ? 0 : limit.value_or(0), late_lookup)) {
      rel.query = std::move(*below);
    } else if (gb_keys.empty() && !has_distinct_agg) {
      // Global aggregation (including implicit grouping for SELECT 1 FROM t HAVING ... without aggregates!).
      if (gb_aggs.empty()) {
        std::string dummy_cnt = st.FreshCol("__gcnt");
        gb_aggs.push_back(CountRows().Alias(dummy_cnt));
        post_cols.push_back({"", "", dummy_cnt, detail::FoldAscii(dummy_cnt), dummy_cnt, Type::Int64, false, true});
      }
      rel.query = rel.query.Select(std::move(gb_aggs));
    } else {
      // GroupBy binds a lone distinct aggregate in two stages. A companion
      // row count selects its native distinct plan. No projection reads the
      // count, so column pruning drops it before execution.
      const bool single = gb_aggs.size() == 1 && PreferSingleStageDistinctCount(rel, genv);
      if (single) gb_aggs.push_back(CountRows().Alias(st.FreshCol("__gcnt")));
      const auto many = single ? std::optional(false) : has_distinct_agg && gb_aggs.size() > 1 ? HasManyGroups(rel, genv, 256) : std::nullopt;
      rel.query = many ? detail::QueryAccess::GroupBy(rel.query, std::move(gb_keys), std::move(gb_aggs), many)
                       : GroupByKeys(rel.query, std::move(gb_keys), std::move(gb_aggs));
    }
    // Keep pre-agg column list in `pre_cols` for matching column-based GROUP BY keys,
    // while `rel.columns` now reflects the post-aggregate relation!
    auto pre_cols = std::move(rel.columns);
    rel.columns = std::move(post_cols);
    // The groups are new rows; what the tables' keys said about the old ones is spent.
    rel.keys.clear();
    rel.equal.clear();
    if (rows && resolved_group_by.empty()) {
      RestoreEmptyGroups(st, rel, *rows, genv);
      rows->single = true;
    }

    // Rewrite any SELECT / HAVING / ORDER BY AST nodes that match a GROUP BY key or collected aggregate
    // directly to their physical columns in `rel.columns`! This makes post-agg decorrelation (e.g. TPC-H Q11!)
    // and window functions over aggregates completely seamless!
    // The columns among the keys are looked up once. To compare each of them with each column of SELECT * takes long for a wide table.
    std::map<std::vector<std::string>, const std::string*> column_keys;
    for (const auto& gk : genv.keys)
      if (auto path = gk.ast ? ColumnPath(*gk.ast, pre_cols) : std::vector<std::string>{}; !path.empty()) column_keys.try_emplace(std::move(path), &gk.physical);
    // The physical column of the key that `ast` is, or null.
    const auto key_of = [&](const ExprAst& ast) QUIXOTE_OWN_FRAME -> const std::string* {
      if (const auto path = ColumnPath(ast, pre_cols); !path.empty()) {
        const auto found = column_keys.find(path);
        return found == column_keys.end() ? nullptr : found->second;
      }
      const auto found = std::ranges::find_if(genv.keys, [&](const auto& gk) { return gk.ast && AstStructurallyEqual(ast, *gk.ast, &pre_cols); });
      return found == genv.keys.end() ? nullptr : &found->physical;
    };
    // s.a can also be a field of the struct s, which is a key as a whole.
    auto field_of_key = [&](const ExprAst& ast) QUIXOTE_OWN_FRAME -> ExprAst {
      if (ast.qualifier.empty() || ResolveColumn(pre_cols, ast.qualifier, ast.text, ast.pos, true)) return ast;
      auto key = Node(ExprKind::Column, ast.pos, ast.qualifier);
      const auto* physical = key_of(key);
      if (!physical) return ast;
      key.text = key.physical = *physical;
      auto name = Node(ExprKind::String, ast.pos, ast.text);
      auto field = Node(ExprKind::Call, ast.pos, "struct_field");
      field.args.push_back(std::move(key));
      field.args.push_back(std::move(name));
      SetNesting(field);
      return field;
    };
    const auto column_of_group = [](const std::string& physical, const ExprAst& part) {
      auto col = Node(ExprKind::Column, part.pos);
      col.text = part.spelling.empty() ? physical : std::string(part.spelling);  // for errors
      col.physical = physical;
      return col;
    };
    // GROUPING(...) is a column with grouping sets, and otherwise zero.
    const auto grouping_value = [&](const ExprAst& ast) QUIXOTE_OWN_FRAME -> ExprAst {
      for (const auto& gc : grouping_calls)
        for (const auto& call : gc.asts)
          if (AstStructurallyEqual(call, ast)) return column_of_group(gc.physical, ast);
      if (has_grouping_sets) return ast;  // It has not been collected, and fails when it is bound.
      if (sel.group_by.empty() && !sel.group_by_all) Fail(ast.pos, "GROUPING() requires a GROUP BY clause");
      if (ast.flag) Fail(ast.pos, "GROUPING() does not support DISTINCT");
      if (ast.filter) Fail(ast.pos, "GROUPING() does not support FILTER");
      if (ast.args.size() > 63) Fail(ast.pos, "GROUPING() supports at most 63 arguments");
      for (const auto& arg : ast.args) {
        auto same = [&](const ExprAst& g) { return AstStructurallyEqual(g, arg); };
        if (!find_key_index(resolved_group_by, pre_cols, arg) && std::ranges::none_of(sel.group_by, same)) {
          if (!st.outer_scopes.empty()) RefuseOuterAggregate(st, ast, pre_cols);
          Fail(arg.pos, "GROUPING() argument must appear in GROUP BY");
        }
      }
      auto zero = Node(ExprKind::Number, ast.pos, "0");
      // Wrap in a resolved Int64 cast so ORDER BY grouping(...) does not treat 0 as a column position.
      auto typed_zero = Node(ExprKind::Cast, ast.pos, "bigint");
      typed_zero.resolved_type = std::make_shared<const Type>(Type::Int64);
      typed_zero.args.push_back(std::move(zero));
      return typed_zero;
    };
    // The same for what a subquery reads of the groups.
    const auto rewrite_subquery = [&](const std::shared_ptr<QueryAst>& sub) {
      std::optional<Position> unclear;
      auto out = !into_subqueries ? nullptr : ReplaceOuterParts(st, sub, pre_cols, [&](const ExprAst& part, size_t) -> std::optional<ExprAst> {
        if (const auto* physical = key_of(part)) return column_of_group(*physical, part);
        if (IsGroupingCall(part)) return grouping_value(part);
        if (!IsAggregateCall(part)) return std::nullopt;
        return column_of_group(detail::ExprAccess::Get(BindExpr(st, part, pre_cols, &genv).expr).name, part);
      }, [&](const ExprAst& part) {
        for (const auto& gk : genv.keys)
          if (gk.ast && gk.ast->kind != ExprKind::Column && AstStructurallyEqual(part, *gk.ast, &pre_cols)) unclear = part.pos;
      });
      // Computed from its columns, the key would have a value where the grouping set leaves it out.
      if (unclear && has_grouping_sets)
        Fail(*unclear, "it is not clear whether this is the group key of the query around the subquery or reads columns in its FROM; "
                       "compute the key in a subquery in FROM and group by its column", ErrorCode::NotImplemented);
      return out ? out : sub;
    };
    auto rewrite_post_agg = [&](auto& self, const ExprAst& ast) -> ExprAst {
      detail::CheckStack(ast.nesting);
      if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) {
        if (!into_subqueries) return ast;
        ExprAst out = ast;
        out.subquery = rewrite_subquery(ast.subquery);
        return out;
      }
      if (const auto* physical = key_of(ast)) return PhysicalColumn(*physical, ast.pos);
      if (ast.kind == ExprKind::Call && !ast.window) {
        if (IsGroupingCall(ast)) return grouping_value(ast);
        if (IsAggregateCall(ast)) {
          auto bv = BindExpr(st, ast, pre_cols, &genv);
          const std::string phys = detail::ExprAccess::Get(bv.expr).name;
          return PhysicalColumn(phys, ast.pos);
        }
      }
      // If a bare column was NOT in GROUP BY, verify it's not an ungrouped column!
      if (ast.kind == ExprKind::Column && ast.physical.empty()) {
        // Note: could be an output alias in ORDER BY (handled later), so only check inside SELECT/HAVING.
        return field_of_key(ast);
      }
      ExprAst out = ast;
      if (out.subquery) out.subquery = rewrite_subquery(out.subquery);
      for (size_t i = 0; i < out.args.size(); ++i) out.args[i] = self(self, out.args[i]);
      if (out.filter) out.filter = std::make_shared<ExprAst>(self(self, *out.filter));
      if (out.window) {
        auto win = std::make_shared<WindowAst>(*out.window);
        for (auto& p : win->partition_by) p = self(self, p);
        for (auto& o : win->order_by) o.expr = self(self, o.expr);
        out.window = std::move(win);
      }
      return out;
    };

    // Enforce ungrouped column check in rewritten SELECT & HAVING ASTs:
    auto check_no_ungrouped = [&](auto& self, const ExprAst& ast) -> void {
      if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) {
        return;
      }
      // A star names its columns physically. One that is still an input column has no group.
      const bool star_column = ast.kind == ExprKind::Column && !ast.physical.empty() &&
                               std::ranges::find(pre_cols, ast.physical, &ColumnRef::physical) != pre_cols.end();
      if (star_column || (ast.kind == ExprKind::Column && ast.physical.empty())) {
        if (ast.qualifier.empty() && !ast.flag) {
          const auto folded = detail::FoldAscii(ast.text);
          if ((folded == "current_date" || folded == "current_timestamp" || folded == "localtimestamp") && !ScopeHas(pre_cols, ast)) {
            return;
          }
        }
        FailUngrouped(st, ast, pre_cols);
      }
      std::exception_ptr error;
      try {
        for (const auto& a : ast.args) self(self, a);
      } catch (const EngineError&) {
        error = std::current_exception();
      }
      if (error) {  // not in the handler, as in WithCleanup
        RefuseUnsupportedCall(st, ast, pre_cols);
        std::rethrow_exception(std::move(error));
      }
      if (ast.filter) self(self, *ast.filter);
      if (ast.window) {
        for (const auto& p : ast.window->partition_by) self(self, p);
        for (const auto& o : ast.window->order_by) self(self, o.expr);
      }
    };

    for (auto& it : items) {
      it.expr = rewrite_post_agg(rewrite_post_agg, it.expr);
      check_no_ungrouped(check_no_ungrouped, it.expr);
    }
    if (having_ast) {
      ExprAst h_ast = rewrite_post_agg(rewrite_post_agg, *having_ast);
      check_no_ungrouped(check_no_ungrouped, h_ast);
      ApplyConjuncts(st, rel, Conjuncts(h_ast));
    }
    // Functions of the host that take an aggregate, once for each group that is left.
    HostCalls group_calls(st, rel, true);
    const bool calls_with_groups = group_calls.In(items);
    if (calls_with_groups) {
      if (limit && *limit && !offset && order_by.empty() && !sel.distinct && sel.distinct_on.empty() && !qualify_ast &&
          std::ranges::none_of(items, [](const auto& it) { return ContainsWindow(it.expr) || ContainsUnnest(it.expr); })) {
        rel.query = rel.query.Limit(*limit);
        limit.reset();
      }
      group_calls.Take(items);
    }
    if (source_key && items.front().expr.kind == ExprKind::Column &&
        items.front().expr.physical == genv.keys.front().physical) {
      GroupedKeys keys{rel.source->object, *source_key, genv.keys.front().physical, {}, rel.query};
      for (const auto& agg : genv.aggs) {
        if (auto id = IdentifyAggregate(agg, pre_cols)) keys.values.emplace(*id, agg.physical);
      }
      if (!keys.values.empty()) grouped_keys = std::make_shared<const GroupedKeys>(std::move(keys));
    }
    if (qualify_ast) {
      *qualify_ast = rewrite_post_agg(rewrite_post_agg, *qualify_ast);
      if (calls_with_groups) group_calls.TakeFrom(*qualify_ast);
      check_no_ungrouped(check_no_ungrouped, *qualify_ast);
    }
    // An unqualified ORDER BY name refers to an output alias before an input column,
    // so leave alias references for the output-name match below.
    std::unordered_set<std::string> aliases;
    for (const auto& it : items) {
      if (!it.alias.empty()) aliases.insert(detail::FoldAscii(it.alias));
    }
    for (auto& o : eff_order_by) {
      // An ordinal names a SELECT output even when a group key has the same literal value.
      if (o.expr.kind == ExprKind::Number && !o.expr.flag) continue;
      const bool alias_ref = o.expr.kind == ExprKind::Column && o.expr.qualifier.empty() &&
                             o.expr.physical.empty() && aliases.count(detail::FoldAscii(o.expr.text));
      if (alias_ref) continue;
      o.expr = rewrite_post_agg(rewrite_post_agg, o.expr);
      if (calls_with_groups) group_calls.TakeFrom(o.expr);
    }
    for (auto& d : eff_distinct_on) {
      const bool alias_ref = d.kind == ExprKind::Column && d.qualifier.empty() &&
                             d.physical.empty() && aliases.count(detail::FoldAscii(d.text));
      // Keep literals untouched so DISTINCT ON resolves integer ordinals and rejects
      // non-integer or negative literals instead of matching a grouped constant.
      const bool literal =
          d.kind == ExprKind::Number || d.kind == ExprKind::String || d.kind == ExprKind::Boolean ||
          d.kind == ExprKind::Null || d.kind == ExprKind::Date || d.kind == ExprKind::Timestamp ||
          d.kind == ExprKind::Decimal ||
          (d.kind == ExprKind::Unary && d.text == "-" && d.args.size() == 1 &&
           d.args[0].kind == ExprKind::Number && !d.args[0].flag);
      if (alias_ref || literal) continue;
      d = rewrite_post_agg(rewrite_post_agg, d);
      if (calls_with_groups) group_calls.TakeFrom(d);
    }
  }

  // 5. Decorrelate scalar and mark subqueries in SELECT items, ORDER BY, and DISTINCT ON.
  // Materialize window functions used inside IN / ANY / ALL probes before mark lowering binds them,
  // recording them in `windows` so later clauses reuse the same columns instead of recomputing.
  std::vector<WindowBinding> windows;
  std::vector<ComputedKey> partition_keys;
  size_t materialized_windows = 0;
  auto materialize_probe_windows = [&](auto& self, ExprAst& ast, bool in_probe) -> void {
    detail::CheckStack(ast.nesting);
    if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) return;
    if (ast.kind == ExprKind::InSubquery || ast.kind == ExprKind::QuantifiedSubquery) {
      if (!ast.args.empty()) self(self, ast.args[0], true);
      return;
    }
    // The probe is computed before the rows are made.
    if (in_probe && ast.kind == ExprKind::Call && (ast.text == "unnest" || ast.text == "unlist"))
      Fail(ast.pos, ast.text + " cannot be compared with a subquery by IN, ANY or ALL. Call it in a subquery in FROM", ErrorCode::NotImplemented);
    if (in_probe && ast.kind == ExprKind::Call && ast.window) {
      auto bv = BindExpr(st, ast, rel.columns, nullptr, &windows);
      if (windows.size() > materialized_windows) {
        ApplyWindowStages(st, rel, windows, partition_keys, materialized_windows);
        materialized_windows = windows.size();
      }
      std::string phys;
      if (detail::ExprAccess::Get(bv.expr).op == detail::Op::Column) {
        phys = detail::ExprAccess::Get(bv.expr).name;
      } else {
        phys = st.FreshCol("__pwin");
        std::vector<Expr> pproj;
        pproj.reserve(rel.columns.size() + 1);
        for (const auto& c : rel.columns) pproj.push_back(Col(c.physical));
        pproj.push_back(std::move(bv.expr).Alias(phys));
        rel.query = rel.query.Select(std::move(pproj));
        rel.columns.push_back({"", "", phys, detail::FoldAscii(phys), phys, bv.type, true, true, false, bv.whole});
      }
      ast = PhysicalColumn(phys, ast.pos);
      return;
    }
    for (auto& a : ast.args) self(self, a, in_probe);
  };
  for (auto& it : items) {
    if (ContainsSubquery(it.expr)) {
      materialize_probe_windows(materialize_probe_windows, it.expr, false);
      it.expr = DecorrelateScalarSubqueries(st, rel, it.expr);
    }
  }
  for (auto& o : eff_order_by) {
    if (ContainsSubquery(o.expr)) {
      materialize_probe_windows(materialize_probe_windows, o.expr, false);
      o.expr = DecorrelateScalarSubqueries(st, rel, o.expr);
    }
  }
  for (auto& d : eff_distinct_on) {
    if (ContainsSubquery(d)) {
      materialize_probe_windows(materialize_probe_windows, d, false);
      d = DecorrelateScalarSubqueries(st, rel, d);
    }
  }

  // 6. Bind SELECT expressions (collecting any window functions first).
  std::vector<BoundVal> bound_items;
  bound_items.reserve(items.size());
  std::vector<bool> untyped_items, plain_items;
  std::vector<std::shared_ptr<const Untyped>> open_parts;
  std::vector<std::vector<size_t>> untyped_param_lists;
  std::vector<UnnestCall> unnest_calls;
  const bool untyped_input = std::ranges::any_of(rel.columns, [](const ColumnRef& c) { return c.untyped_null || c.untyped_parts; });
  for (const auto& it : items) {
    auto bv = [&] {
      const UnnestScope scope(st, &unnest_calls);
      return BindExpr(st, it.expr, rel.columns, nullptr, &windows);
    }();
    // A column that passes through a bare NULL from a derived table or VALUES stays untyped.
    bool untyped = bv.is_untyped_null, plain = untyped && IsPureUntypedNullExpr(bv.expr);
    std::vector<size_t> item_untyped_params;
    if (bv.is_untyped_null) CollectUntypedParams(bv, item_untyped_params);
    if (untyped_input && it.expr.kind == ExprKind::Column) {
      for (const auto& c : rel.columns) {
        if ((c.untyped_null || c.untyped_parts) && ((!it.expr.physical.empty() && c.physical == it.expr.physical) ||
                               (it.expr.physical.empty() &&
                                &c == ResolveColumn(rel.columns, it.expr.qualifier, it.expr.text, it.expr.pos, true)))) {
          untyped = c.untyped_null;
          plain = c.plain_null;
          bv.untyped_parts = c.untyped_parts;
          if (item_untyped_params.empty()) item_untyped_params = c.untyped_params;
        }
      }
    }
    untyped_items.push_back(untyped);
    plain_items.push_back(plain);
    open_parts.push_back(untyped ? nullptr : bv.untyped_parts);
    untyped_param_lists.push_back(std::move(item_untyped_params));
    if (bv.is_untyped_null) bv = DefaultUntypedNull(st, std::move(bv), Type::Int32);
    bound_items.push_back(std::move(bv));
  }

  // 6b. Bind QUALIFY predicate (collecting its window functions into the same window list).
  // When QUALIFY contains a subquery, extract window calls first so windows run on all rows
  // before any IN/EXISTS semi-join or post-window filter removes rows.
  std::optional<Expr> qualify_expr;
  struct QualifyComputed {
    std::string physical;
    Expr expr;
    Type type;
    bool whole;
  };
  std::vector<QualifyComputed> qualify_computed;
  if (qualify_ast) {
    if (!ContainsSubquery(*qualify_ast)) {
      auto qb = CoerceTo(st, BindExpr(st, *qualify_ast, rel.columns, nullptr, &windows, Type::Boolean),
                         Type::Boolean, qualify_ast->pos);
      qualify_expr = std::move(qb.expr);
    } else {
      auto extract_qualify_windows = [&](auto& self, const ExprAst& ast) -> ExprAst {
        detail::CheckStack(ast.nesting);
        if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) return ast;
        if (ast.kind == ExprKind::InSubquery) {
          ExprAst out = ast;
          if (!out.args.empty()) out.args[0] = self(self, out.args[0]);
          return out;
        }
        if (ast.kind == ExprKind::Call && ast.window) {
          ExprAst wcall = ast;
          for (auto& a : wcall.args) a = DecorrelateScalarSubqueries(st, rel, a);
          auto bv = BindExpr(st, wcall, rel.columns, nullptr, &windows);
          std::string phys;
          if (detail::ExprAccess::Get(bv.expr).op == detail::Op::Column) {
            phys = detail::ExprAccess::Get(bv.expr).name;
          } else {
            phys = st.FreshCol("__qwin");
            qualify_computed.push_back({phys, std::move(bv.expr), bv.type, bv.whole});
          }
          return PhysicalColumn(phys, ast.pos);
        }
        ExprAst out = ast;
        for (size_t i = 0; i < out.args.size(); ++i) out.args[i] = self(self, out.args[i]);
        if (out.filter) out.filter = std::make_shared<ExprAst>(self(self, *out.filter));
        return out;
      };
      *qualify_ast = extract_qualify_windows(extract_qualify_windows, *qualify_ast);
    }
  }

  // 7. Compute output column display names (deterministic deduplication).
  std::vector<std::string> out_names = UniqueOutputNames(raw_names);

  // 8. Bind ORDER BY (resolving 1-based positions, output aliases, or input expressions).
  std::vector<Expr> proj_exprs;
  proj_exprs.reserve(items.size() + eff_order_by.size());
  std::vector<ColumnRef> out_cols;
  out_cols.reserve(items.size());
  std::unordered_set<std::string> proj_names;
  proj_names.reserve(items.size() + eff_order_by.size());
  for (size_t i = 0; i < items.size(); ++i) {
    std::string phys = out_names[i];
    proj_names.insert(phys);
    proj_exprs.push_back(std::move(bound_items[i].expr).Alias(phys));
    out_cols.push_back({"", "", phys, detail::FoldAscii(phys), phys, bound_items[i].type, true, false,
                        untyped_items[i], bound_items[i].whole, std::move(untyped_param_lists[i]),
                        phys == raw_names[i] ? std::string() : raw_names[i]});
    out_cols.back().plain_null = plain_items[i];
    out_cols.back().untyped_parts = std::move(open_parts[i]);
  }

  // The output a bare name in ORDER BY or DISTINCT ON stands for. Output names are unique by now.
  auto output_named = [&](const ExprAst& e) -> const ColumnRef* {
    if (e.kind != ExprKind::Column || !e.qualifier.empty() || !e.physical.empty()) return nullptr;
    const auto it = std::ranges::find(out_cols, detail::FoldAscii(e.text), &ColumnRef::folded_name);
    return it == out_cols.end() ? nullptr : &*it;
  };
  std::vector<SortKey> sort_keys;
  size_t extra_sort_cols = 0;
  std::optional<UnnestScope> order_scope(std::in_place, st, &unnest_calls);
  for (const auto& o : eff_order_by) {
    if (o.expr.kind == ExprKind::Number && !o.expr.flag) {
      const int64_t idx = ParseSqlInt64(o.expr.text, o.expr.pos);
      if (idx < 1 || static_cast<uint64_t>(idx) > out_cols.size()) {
        Fail(o.expr.pos, "ORDER BY position " + std::to_string(idx) + " is out of range");
      }
      sort_keys.push_back({out_cols[static_cast<size_t>(idx - 1)].physical, o.descending, o.nulls_first});
      continue;
    }
    if (const ColumnRef* output = output_named(o.expr)) {
      sort_keys.push_back({output->physical, o.descending, o.nulls_first});
      continue;
    }
    // Check if ORDER BY expression structurally matches one of the SELECT item expressions!
    bool matched_select = false;
    for (size_t i = 0; i < items.size(); ++i) {
      if (AstStructurallyEqual(o.expr, items[i].expr, &rel.columns)) {
        sort_keys.push_back({out_cols[i].physical, o.descending, o.nulls_first});
        matched_select = true;
        break;
      }
    }
    if (matched_select) continue;

    if (sel.distinct) {
      Fail(o.expr.pos, "ORDER BY expressions must appear in SELECT list when DISTINCT is specified");
    }
    // Evaluate extra sort expression before projection, sort, then drop it.
    // Collect any window functions into the shared window list so they evaluate before QUALIFY.
    auto ob = BindExpr(st, o.expr, rel.columns, nullptr, &windows);
    if (ob.is_untyped_null) ob = DefaultUntypedNull(st, std::move(ob), Type::Int32);
    std::string sp;
    do { sp = st.FreshCol("__ord"); } while (!proj_names.insert(sp).second);
    proj_exprs.push_back(std::move(ob.expr).Alias(sp));
    sort_keys.push_back({sp, o.descending, o.nulls_first});
    ++extra_sort_cols;
  }

  // Resolve DISTINCT ON partition keys against SELECT outputs, already-projected ORDER BY
  // expressions, or input expressions (collecting any window functions into the shared window
  // list so they evaluate before QUALIFY, while DISTINCT ON itself runs after QUALIFY).
  std::vector<std::string> distinct_on_cols;
  auto push_distinct_on = [&](const std::string& col) {
    if (std::find(distinct_on_cols.begin(), distinct_on_cols.end(), col) == distinct_on_cols.end()) {
      distinct_on_cols.push_back(col);
    }
  };
  for (const auto& d : eff_distinct_on) {
    if (d.kind == ExprKind::Number && !d.flag) {
      const int64_t idx = ParseSqlInt64(d.text, d.pos);
      if (idx < 1 || static_cast<uint64_t>(idx) > out_cols.size()) {
        Fail(d.pos, "DISTINCT ON position " + std::to_string(idx) + " is out of range");
      }
      push_distinct_on(out_cols[static_cast<size_t>(idx - 1)].physical);
      continue;
    }
    if (d.kind == ExprKind::Unary && d.text == "-" && d.args.size() == 1 &&
        d.args[0].kind == ExprKind::Number && !d.args[0].flag) {
      Fail(d.pos, "DISTINCT ON position -" + d.args[0].text + " is out of range");
    }
    if ((d.kind == ExprKind::Number && d.flag) || d.kind == ExprKind::String ||
        d.kind == ExprKind::Boolean || d.kind == ExprKind::Null || d.kind == ExprKind::Date ||
        d.kind == ExprKind::Timestamp || d.kind == ExprKind::Decimal) {
      Fail(d.pos, "DISTINCT ON non-integer literal has no effect");
    }
    if (const ColumnRef* output = output_named(d)) {
      push_distinct_on(output->physical);
      continue;
    }
    bool matched = false;
    for (size_t i = 0; i < items.size(); ++i) {
      if (AstStructurallyEqual(d, items[i].expr, &rel.columns)) {
        push_distinct_on(out_cols[i].physical);
        matched = true;
        break;
      }
    }
    if (matched) continue;
    for (size_t i = 0; i < eff_order_by.size(); ++i) {
      if (AstStructurallyEqual(d, eff_order_by[i].expr, &rel.columns)) {
        push_distinct_on(sort_keys[i].name);
        matched = true;
        break;
      }
    }
    if (matched) continue;
    auto db = BindExpr(st, d, rel.columns, nullptr, &windows);
    if (db.is_untyped_null) db = DefaultUntypedNull(st, std::move(db), Type::Int32);
    std::string dp;
    do { dp = st.FreshCol("__don"); } while (!proj_names.insert(dp).second);
    proj_exprs.push_back(std::move(db.expr).Alias(dp));
    push_distinct_on(dp);
    ++extra_sort_cols;
  }

  order_scope.reset();
  ApplyWindowStages(st, rel, windows, partition_keys, materialized_windows);
  // A condition on SELECT date_trunc('day', t) AS day, ... OVER (PARTITION BY date_trunc('day', t)) has to be one on the key. Then it can go
  // below the window, see PushFiltersBelowGroupings.
  for (size_t i = 0; i < items.size() && !partition_keys.empty(); ++i)
    for (const auto& key : partition_keys)
      if (AstStructurallyEqual(items[i].expr, *key.written, &rel.columns)) proj_exprs[i] = Col(key.physical).Alias(out_names[i]);
  if (!qualify_computed.empty()) {
    std::vector<Expr> qproj;
    qproj.reserve(rel.columns.size() + qualify_computed.size());
    for (const auto& c : rel.columns) qproj.push_back(Col(c.physical));
    for (auto& qc : qualify_computed) {
      qproj.push_back(std::move(qc.expr).Alias(qc.physical));
      rel.columns.push_back({"", "", qc.physical, detail::FoldAscii(qc.physical), qc.physical, qc.type, true, true, false, qc.whole});
    }
    rel.query = rel.query.Select(std::move(qproj));
  }
  if (qualify_expr) {
    rel.query = rel.query.Filter(std::move(*qualify_expr));
  } else if (qualify_ast) {
    ApplyConjuncts(st, rel, Conjuncts(*qualify_ast));
  }
  if (!unnest_calls.empty()) grouped_keys.reset();  // From here on a group can have any number of rows.
  ApplyUnnestCalls(rel, std::move(unnest_calls), rows);
  if (late_lookup && limit && !sort_keys.empty() && !sel.distinct && distinct_on_cols.empty() &&
      SameQuery(rel.query, late_lookup->groups)) {
    if (auto page = FetchRankedGroups(st, *late_lookup, proj_exprs, sort_keys, *limit, offset)) {
      rel.query = std::move(*page);
      sort_keys.clear();
      limit.reset();
      offset = 0;
    }
  }
  if (rows) {
    for (auto& key : rows->keys) {
      std::string name;
      do { name = st.FreshCol("__dk"); } while (!proj_names.insert(name).second);
      proj_exprs.push_back(Col(key).Alias(name));
      key = std::move(name);
    }
    Query q = rel.query.Select(std::move(proj_exprs));
    if (sel.distinct) q = q.Distinct();
    // Measured, one thread: with 20 rows for each domain row a window takes half the time, with 200 rows twice the time.
    constexpr double kManyRows = 100;
    std::optional<Query> first;
    if (limit == 1 && !offset && !out_cols.empty() && EstimateCardinality(q) >= kManyRows * EstimateCardinality(rows->domain.rel.query)) {
      std::vector<std::string> columns;
      for (const auto& c : out_cols) columns.push_back(c.physical);
      first = FirstForDomain(st, q, rows->keys, columns, sort_keys);
    }
    if (first) q = std::move(*first);
    else if (limit || offset) q = LimitForDomain(st, q, rows->keys, sort_keys, limit, offset);
    rows->single = rows->single || (limit && *limit <= 1);
    if (rows->ordered && !rows->single && !sort_keys.empty()) q = q.Sort(std::move(sort_keys));
    std::vector<Expr> proj;
    for (const auto& c : out_cols) proj.push_back(Col(c.physical));
    for (const auto& key : rows->keys) proj.push_back(Col(key));
    return {q.Select(std::move(proj)), std::move(out_cols)};
  }
  Query q = rel.query.Select(std::move(proj_exprs));
  if (!distinct_on_cols.empty()) {
    std::string rn_col;
    do { rn_col = st.FreshCol("__don_rn"); } while (!proj_names.insert(rn_col).second);
    q = q.Window(distinct_on_cols, sort_keys, {RowNumber().Alias(rn_col)})
         .Filter(Col(rn_col).Equal(Lit(int64_t{1})));
    ++extra_sort_cols;
  }
  if (sel.distinct) q = q.Distinct();
  if (!sort_keys.empty()) q = q.Sort(std::move(sort_keys));
  if (limit || offset > 0) {
    const uint64_t lim = limit ? *limit : (std::numeric_limits<uint64_t>::max() - offset);
    q = q.Limit(lim, offset);
  }
  if (extra_sort_cols > 0) {
    std::vector<Expr> drop_extra;
    drop_extra.reserve(out_cols.size());
    for (const auto& c : out_cols) drop_extra.push_back(Col(c.physical));
    q = q.Select(std::move(drop_extra));
  }
  Relation out{std::move(q), std::move(out_cols)};
  out.grouped_keys = std::move(grouped_keys);
  return out;
}

Relation PlanSelectQuery(PlannerState& st, const SelectAst& sel, const std::vector<OrderAst>& order_by,
                         std::optional<uint64_t> limit, uint64_t offset, const Relation* aggregate_parent, DomainRows* rows = nullptr) {
  // With grouping sets, a computed key is null where it is left out, although its columns can be there. A subquery that
  // computes it from them would not fail. So its value is always handed in.
  const bool sets = !sel.grouping_sets.empty();
  const auto keys = rows ? rows->keys : std::vector<std::string>();
  const bool single = rows && rows->single;
  return PlanWithSubqueries(st, sel, [&] {
    if (rows) {
      rows->keys = keys;
      rows->single = single;
    }
    return PlanSelectOnce(st, sel, order_by, limit, offset, aggregate_parent, rows,
                          sets || st.reads.aggregates.contains(sel.pos.offset));
  });
}

// Lines up the inputs of UNION BY NAME: the left columns in order, then those only the
// right has. A column one input lacks becomes an untyped NULL there, which takes the
// other's type and is never read from the input.
void PairColumnsByName(Relation& left, Relation& right, Position pos) {
  auto check_unique = [&](const Relation& rel) {
    for (const auto& c : rel.columns) {
      if (c.written_name.empty()) continue;
      Fail(pos, "UNION BY NAME needs unique names, but '" + c.written_name + "' is selected more than once");
    }
  };
  check_unique(left);
  check_unique(right);
  auto missing = [](const ColumnRef& other) {
    ColumnRef c;
    c.name = other.name;
    c.folded_name = other.folded_name;
    c.type = other.type;
    c.untyped_null = c.plain_null = true;
    c.whole = other.whole;
    return c;
  };
  std::vector<ColumnRef> paired;
  std::vector<bool> used(right.columns.size());
  for (const auto& lc : left.columns) {
    const auto it = std::ranges::find(right.columns, lc.folded_name, &ColumnRef::folded_name);
    if (it != right.columns.end()) used[static_cast<size_t>(it - right.columns.begin())] = true;
    paired.push_back(it == right.columns.end() ? missing(lc) : *it);
  }
  for (size_t i = 0; i < right.columns.size(); ++i) {
    if (used[i]) continue;
    left.columns.push_back(missing(right.columns[i]));
    paired.push_back(right.columns[i]);
  }
  right.columns = std::move(paired);
}

void RequireSameColumnCount(const Relation& left, const Relation& right, Position pos) {
  if (left.columns.size() == right.columns.size()) return;
  Fail(pos, "set operation inputs must have the same number of columns (" + std::to_string(left.columns.size()) +
                " vs " + std::to_string(right.columns.size()) + ")");
}

// INTERSECT or EXCEPT without ALL as a join, if that is likely to take less. A set operation groups the rows
// of both sides. The join only makes the rows of one side distinct, and looks for them in the other one, which
// a file scan can answer without reading most of the rows. `left` and `right` have the same types.
std::optional<Query> SetOperationAsJoin(PlannerState& st, const Query& left, const Query& right, bool intersect) {
  constexpr double kFewRows = 10'000;  // Then neither takes long, and one step is simpler than several.
  const auto& names = left.schema().fields;
  const auto other_fields = right.schema().fields;
  bool integers = names.size() <= 2;
  for (const auto& field : names) {
    // A join compares numbers with a fraction in its own way, and has no nested keys.
    if (field.type.is_floating() || field.type.is_nested()) return std::nullopt;
    integers = integers && (field.type == Type::Int64 || field.type == Type::Int32 || field.type == Type::Date32);
  }
  if (names.empty() || st.inferred_params) return std::nullopt;
  const double lrows = EstimateCardinality(left), rrows = EstimateCardinality(right);
  const double few = std::min(lrows, rrows), many = std::max(lrows, rrows);
  // Without a short way for the keys, distinct rows and a join together take longer than one grouping.
  if (many < kFewRows || (!integers && few * 4 > many)) return std::nullopt;

  Schema schema = left.schema();
  for (size_t i = 0; i < names.size(); ++i) schema.fields[i].nullable |= other_fields[i].nullable;

  // The rows of the result come from `kept`. Those of an INTERSECT are in both sides.
  const bool from_right = intersect && rrows < lrows;
  const auto renamed = [&](const Query& query, std::vector<std::string>& keys) {
    std::vector<Expr> columns;
    for (const auto& field : query.schema().fields) {
      keys.push_back(st.FreshCol("__sk"));
      columns.push_back(Col(field.name).Alias(keys.back()));
    }
    return query.Select(std::move(columns));
  };
  std::vector<std::string> kept_keys, other_keys;
  Query kept = renamed(from_right ? right : left, kept_keys);
  const Query other = renamed(from_right ? left : right, other_keys);
  const auto join = [&](const Query& rows) {
    const auto type = intersect ? JoinType::LeftSemi : JoinType::LeftAnti;
    return EstimateCardinality(rows) <= EstimateCardinality(other)
        ? other.Join(rows, other_keys, kept_keys, FlipJoinType(type))
        : rows.Join(other, kept_keys, other_keys, type);
  };
  const auto result = [&](const Query& rows) {
    std::vector<Expr> output;
    for (size_t i = 0; i < names.size(); ++i) output.push_back(Col(kept_keys[i]).Alias(names[i].name));
    return detail::QueryAccess::WithSchema(rows.Select(std::move(output)), std::move(schema));
  };

  // NULL is equal to NULL here, but not in a join.
  std::vector<Expr> kept_nulls, other_nulls;
  for (size_t i = 0; i < names.size(); ++i) {
    if (!names[i].nullable || !other_fields[i].nullable) continue;
    kept_nulls.push_back(Col(kept_keys[i]).IsNull());
    other_nulls.push_back(Col(other_keys[i]).IsNull());
  }
  if (kept_nulls.empty()) return result(join(kept.Distinct()));

  // Rows with a NULL in such a column go through a set operation of their own. So each side is read twice, and has
  // to be a plain scan. Holding the distinct rows instead is only for a few of them, since they would have to fit
  // into memory.
  constexpr double kHeldRows = 100'000;
  if (!FilteredScan(other)) return std::nullopt;
  const bool held = !FilteredScan(kept);
  if (held) {
    if (EstimateCardinality(kept) > kHeldRows) return std::nullopt;
    kept = detail::QueryAccess::ReadWhole(kept.Distinct());
  }
  const Expr kept_null = FoldBalanced(std::move(kept_nulls), &Expr::Or);
  const auto part = [&](Expr condition) {
    const auto rows = kept.Filter(std::move(condition));
    return held ? rows : rows.Distinct();
  };
  Query candidates = other.Filter(FoldBalanced(std::move(other_nulls), &Expr::Or));
  // A larger side is read again only if there is a row with a NULL to look for.
  if (EstimateCardinality(kept) < EstimateCardinality(other))
    candidates = candidates.Join(kept.Filter(kept_null).Limit(1), {}, {}, JoinType::LeftSemi, Lit(true));
  const Query with_null = part(kept_null);
  const Query parts[] = {join(part(kept_null.Not())),
                         intersect ? with_null.Intersect(candidates) : with_null.Except(candidates)};
  return result(detail::UnionAllInOrder(parts));
}

}  // namespace

Relation CombineSetOp(PlannerState& st, const SetOpAst& op, Relation left, Relation right,
                      const std::vector<OrderAst>& order_by,
                      std::optional<uint64_t> limit, uint64_t offset, const std::vector<std::string>& keys, bool ordered) {
  if (op.by_name) PairColumnsByName(left, right, op.pos);
  else RequireSameColumnCount(left, right, op.pos);
  std::vector<Expr> lproj, rproj;
  std::vector<ColumnRef> out_cols;
  for (size_t i = 0; i < left.columns.size(); ++i) {
    const auto& lc = left.columns[i];
    const auto& rc = right.columns[i];
    std::shared_ptr<const Untyped> open;
    const bool with_parts = lc.untyped_parts || rc.untyped_parts;
    std::array sides{BoundVal{lc.untyped_null ? BareNullOf(lc) : Col(lc.physical), lc.type, lc.untyped_null, nullptr, lc.untyped_params, false, lc.untyped_parts},
                     BoundVal{rc.untyped_null ? BareNullOf(rc) : Col(rc.physical), rc.type, rc.untyped_null, nullptr, rc.untyped_params, false, rc.untyped_parts}};
    const std::array<std::pair<const BoundVal*, Position>, 2> both{{{&sides[0], op.pos}, {&sides[1], op.pos}}};
    const Type target = with_parts ? *CommonResultType(both, &open)
                        : lc.untyped_null ? rc.type : rc.untyped_null ? lc.type : CommonSqlType(lc.type, rc.type, op.pos);
    if (lc.untyped_null && !rc.untyped_null && !open) RecordParamTypeIndices(st, lc.untyped_params, target);
    if (rc.untyped_null && !lc.untyped_null && !open) RecordParamTypeIndices(st, rc.untyped_params, target);
    std::vector<size_t> out_untyped_params;
    if (lc.untyped_null && rc.untyped_null) {
      st.types_depend = true;
      for (size_t idx : lc.untyped_params) AppendUniqueParam(out_untyped_params, idx);
      for (size_t idx : rc.untyped_params) AppendUniqueParam(out_untyped_params, idx);
    }
    const std::string name = left.columns[i].name;
    // A bare NULL arm becomes a NULL of the target type; casting its placeholder Int32
    // would fail for types such as DATE.
    const auto as_target = [&](const ColumnRef& c, BoundVal& side) {
      if (with_parts && (c.untyped_null || c.type != target)) return CastTo(st, std::move(side), target, op.pos, false, open).expr;
      // It can have the right type by chance: that of a parameter is a guess until something decides it.
      if (c.untyped_parts) RecordUntypedParams(st, c.untyped_parts, target, open);
      return c.untyped_null ? RewriteUntypedNullExpr(BareNullOf(c), target) : SqlCast(Col(c.physical), c.type, target, op.pos);
    };
    lproj.push_back(as_target(lc, sides[0]).Alias(name));
    rproj.push_back(as_target(rc, sides[1]).Alias(name));
    out_cols.push_back({"", "", name, detail::FoldAscii(name), name, target, true, false,
                        lc.untyped_null && rc.untyped_null, IsWhole(lc.type, lc.whole) && IsWhole(rc.type, rc.whole),
                        std::move(out_untyped_params), lc.written_name});
    out_cols.back().plain_null = lc.plain_null && rc.plain_null;
    out_cols.back().untyped_parts = std::move(open);
  }
  // A UNION that reads another one removes its duplicates too. So a chain of them does that once, at its end, and
  // not again after each part. The casts of each part stay, as they can make values equal. But a side that is converted
  // here comes without its duplicates: there can be millions of them, and each would be converted.
  const auto repeats = [&](const Relation& side) {
    if (!side.union_rows || !SameQuery(side.query, side.union_rows->result)) return false;
    for (size_t i = 0; i < out_cols.size(); ++i)
      if (!side.columns[i].untyped_null && side.columns[i].type != out_cols[i].type) return false;
    return true;
  };
  const bool lrepeats = repeats(left), rrepeats = repeats(right);
  std::optional<Query> all_rows;
  Query combined = [&]() -> Query {
    if (op.kind == SetOpKind::Union) {
      all_rows = (lrepeats ? left.union_rows->repeated : left.query).Select(std::move(lproj))
                     .UnionAll((rrepeats ? right.union_rows->repeated : right.query).Select(std::move(rproj)));
      return all_rows->Distinct();
    }
    Query lq = left.query.Select(lproj);
    Query rq = right.query.Select(rproj);
    if (op.kind == SetOpKind::UnionAll && (lrepeats || rrepeats))
      all_rows = (lrepeats ? left.union_rows->repeated.Select(std::move(lproj)) : lq)
                     .UnionAll(rrepeats ? right.union_rows->repeated.Select(std::move(rproj)) : rq);
    if (op.kind == SetOpKind::Intersect || op.kind == SetOpKind::Except)
      if (auto joined = SetOperationAsJoin(st, lq, rq, op.kind == SetOpKind::Intersect)) return std::move(*joined);
    switch (op.kind) {
      case SetOpKind::Union: break;
      case SetOpKind::UnionAll: return lq.UnionAll(std::move(rq));
      case SetOpKind::Intersect: return lq.Intersect(std::move(rq), false);
      case SetOpKind::IntersectAll: return lq.Intersect(std::move(rq), true);
      case SetOpKind::Except: return lq.Except(std::move(rq), false);
      case SetOpKind::ExceptAll: return lq.Except(std::move(rq), true);
    }
    return lq;
  }();
  std::shared_ptr<const UnionRows> union_rows;
  if (all_rows) union_rows = std::make_shared<UnionRows>(UnionRows{combined, std::move(*all_rows)});

  std::erase_if(out_cols, [&](const ColumnRef& c) { return std::ranges::find(keys, c.physical) != keys.end(); });
  std::vector<SortKey> order;
  if (!order_by.empty()) {
    std::vector<std::string> written;
    for (const auto& c : out_cols) written.push_back(c.written_name.empty() ? c.name : c.written_name);
    for (const auto& o : ExpandOrderByAll(order_by, out_cols.size())) {
      RequireOneOutput(o.expr, false, written, std::vector<bool>(written.size()));
      if (o.expr.kind == ExprKind::Number && !o.expr.flag) {
        const int64_t idx = ParseSqlInt64(o.expr.text, o.expr.pos);
        if (idx < 1 || static_cast<uint64_t>(idx) > out_cols.size()) {
          Fail(o.expr.pos, "ORDER BY position out of range");
        }
        order.push_back({out_cols[static_cast<size_t>(idx - 1)].physical, o.descending, o.nulls_first});
      } else {
        RefuseOuterRead(st, o.expr, out_cols);
        const auto* c = ResolveColumn(out_cols, o.expr.qualifier, o.expr.text, o.expr.pos);
        order.push_back({c->physical, o.descending, o.nulls_first});
      }
    }
  }
  if (!keys.empty() && (limit || offset)) combined = LimitForDomain(st, combined, keys, order, limit, offset);
  if (!order.empty() && ordered) combined = combined.Sort(std::move(order));
  if (keys.empty() && (limit || offset > 0)) {
    const uint64_t lim = limit ? *limit : (std::numeric_limits<uint64_t>::max() - offset);
    combined = combined.Limit(lim, offset);
  }
  Relation out{std::move(combined), std::move(out_cols)};
  out.union_rows = std::move(union_rows);
  return out;
}

namespace {

std::vector<std::string> CteColumnNames(const CteAst& cte, const Relation& rel) {
  std::vector<std::string> names;
  for (const auto& c : rel.columns) names.push_back(c.name);
  if (cte.column_aliases.size() > names.size())
    Fail(cte.pos, "CTE '" + cte.name + "': " + TooManyNames(cte.column_aliases.size(), names.size()));
  std::ranges::copy(cte.column_aliases, names.begin());  // the other columns keep their names
  return names;
}

CteEntry MakeCteEntry(const CteAst& cte, const Relation& rel) {
  CteEntry entry{detail::FoldAscii(cte.name), rel.query, CteColumnNames(cte, rel), {}, {}, {}, {}};
  for (const auto& c : rel.columns) {
    entry.untyped_nulls.push_back(c.untyped_null);
    entry.plain_nulls.push_back(c.plain_null);
    entry.untyped_parts.push_back(c.untyped_parts);
    entry.whole.push_back(c.whole);
    entry.untyped_param_lists.push_back(c.untyped_params);
  }
  return entry;
}

// Whether a recursive query casts a column of its last part to the type of the first. DuckDB casts between
// numbers and Booleans, from and to text, between dates and timestamps, and from a timestamp without a time
// zone to its time.
bool CanStandFor(const Type& from, const Type& to) {
  if (from.is_nested() || to.is_nested()) return false;
  if (from.is_binary() || to.is_binary()) return from.is_binary() && to.is_binary();
  if (from.is_text() || to.is_text()) return true;
  const auto temporal = [](const Type& type) { return type.is_date() || type.is_time() || type.id() == TypeId::Timestamp; };
  if (temporal(from) != temporal(to) || from.is_duration() != to.is_duration()) return false;
  return !temporal(from) || from.is_time() == to.is_time() || (from.id() == TypeId::Timestamp && from.timezone().empty());
}

// The query that is all of `ast`, which has parentheses around it, or null.
const QueryAst* InParentheses(const QueryAst& ast) {
  const auto* sel = std::get_if<SelectAst>(&ast.body);
  return sel && sel->from && sel->from->parenthesized ? sel->from->subquery.get() : nullptr;
}

// What the planner learns about subqueries while it plans for a guess holds types of that guess, so it goes
// away again. The callers refer to what is known already, which therefore stays where it is in memory.
class PlansForGuess {
 public:
  explicit PlansForGuess(PlannerState& st)
      : st_(st), facts_(std::exchange(st.subquery_facts, {})), subqueries_(std::exchange(st.cached_uncorr_in, {})) {}
  ~PlansForGuess() {
    st_.subquery_facts.swap(facts_);
    st_.cached_uncorr_in.swap(subqueries_);
    st_.reads = std::move(reads_);
  }
  PlansForGuess(const PlansForGuess&) = delete;
  PlansForGuess& operator=(const PlansForGuess&) = delete;

 private:
  PlannerState& st_;
  decltype(PlannerState::subquery_facts) facts_;
  decltype(PlannerState::cached_uncorr_in) subqueries_;
  PlannerState::FailedReads reads_ = st_.reads;
};

// The types for the columns of a recursive query that start as a NULL without a type, given the types that its
// last part returns for the types it is given (`plan`). Nothing if there are none.
//
// That part is planned for a guess, then for the types that it returned, until these are the same. The type of a
// column can only repeat the guess, such as max(x) for x itself. A second guess finds those, and they get the type
// of SELECT NULL. They need not be null: coalesce(x, '7') repeats it, too. A condition can rule out a guess, as in
// x < DATE '2024-01-01'.
std::optional<std::vector<Type>> TypesOfNulls(PlannerState& st, size_t columns,
                                              const std::function<std::vector<Type>(const std::vector<Type>&)>& plan) {
  std::vector<std::pair<Type, std::vector<Type>>> settled;  // with their guess
  // An error that does not come from the type of a guess, which every guess would have.
  std::exception_ptr other, same;
  std::optional<std::string> type_error;
  bool one_type_error = true;
  for (const Type& guess : {Type::Int8, Type::Int32, Type::Utf8, Type::Date32, Type::Boolean, Type::Timestamp(TimeUnit::Micro)}) {
    // Only for functions that take nothing else, such as hour(). It must not replace a type that fits.
    if (guess.id() == TypeId::Timestamp && !settled.empty()) break;
    std::vector<Type> types(columns, guess);
    try {
      // A column can take the type of another one of them.
      for (size_t round = 0; round < columns + 2; ++round) {
        auto next = [&] {
          const PlansForGuess guard(st);
          return plan(types);
        }();
        if (std::exchange(types, std::move(next)) != types) continue;
        settled.emplace_back(guess, types);
        break;
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::Type) {
        if (!other) other = std::current_exception();
      } else {
        one_type_error = one_type_error && (!type_error || *type_error == error.what());
        type_error = error.what();
        if (one_type_error) same = std::current_exception();
      }
    }
    st.statement.active.CheckHost();
    if (settled.size() == 2 || (settled.size() == 1 && std::ranges::find(settled[0].second, guess) == settled[0].second.end())) break;
  }
  if (settled.empty()) {
    if (other) std::rethrow_exception(other);
    if (one_type_error && same) std::rethrow_exception(same);
    return std::nullopt;
  }
  auto& [guess, types] = settled[0];
  if (settled.size() == 2)
    for (size_t i = 0; i < columns; ++i)
      if (types[i] == guess) types[i] = settled[1].second[i];
  return std::move(types);
}

// An expression after WITH RECURSIVE. If the part after its last UNION reads the expression itself, that
// part runs in rounds over the rows which the round before added. The name means something else in every
// other place, as it does in DuckDB.
Relation PlanRecursiveCte(PlannerState& st, const CteAst& cte) {
  std::vector<const QueryAst*> levels{cte.query.get()};  // one for each pair of parentheses around the UNION
  while (const auto* inner = InParentheses(*levels.back())) levels.push_back(inner);
  const QueryAst& ast = *levels.back();
  const auto* op = std::get_if<SetOpAst>(&ast.body);
  if (!op || op->by_name || (op->kind != SetOpKind::Union && op->kind != SetOpKind::UnionAll)) return PlanQuery(st, *cte.query);
  std::list<CteScope> ctes;
  for (const auto* level : levels) ctes.emplace_back(st, level->ctes);
  Relation first = PlanQuery(st, *op->left);
  const auto names = CteColumnNames(cte, first);

  // The rows of the recursion have the names and types of the first part. Any of them can be null.
  const bool distinct = op->kind == SetOpKind::Union;
  Relation rows{first.query, first.columns};
  for (auto& c : rows.columns) {
    c.physical = st.FreshCol();
    c.nullable = true;
    c.plain_null = false;
    c.untyped_parts = nullptr;  // The rounds can put values there.
  }
  const auto seed = [&] {
    std::vector<Expr> proj;
    for (size_t i = 0; i < rows.columns.size(); ++i) {
      const auto& from = first.columns[i];
      const auto& to = rows.columns[i];
      proj.push_back((from.untyped_null ? RewriteUntypedNullExpr(BareNullOf(from), to.type) : Col(from.physical)).Alias(to.physical));
    }
    return first.query.Select(std::move(proj));
  };
  // The last part, where `working` stands for the rows of a round.
  const auto plan_last = [&](const Query& working) {
    rows.query = working;
    for (size_t i = 0; i < rows.columns.size(); ++i) rows.columns[i].type = working.schema().fields[i].type;
    st.cte_stack.push_back({MakeCteEntry(cte, rows)});
    const struct Guard {
      PlannerState& st;
      ~Guard() { st.cte_stack.pop_back(); }
    } guard{st};
    return PlanQuery(st, *op->right);
  };

  std::vector<size_t> nulls;
  std::vector<size_t> always_null;  // Of these, the ones that no round gives a value.
  for (size_t i = 0; i < rows.columns.size(); ++i)
    if (rows.columns[i].untyped_null) nulls.push_back(i);
  if (!nulls.empty() && !st.inferred_params) {
    for (const auto i : nulls) rows.columns[i].untyped_null = false;  // the rounds can put values there
    std::vector<bool> whole, bare;  // ColumnRef::whole and ::untyped_null for what `plan` has found
    const auto plan = [&](const std::vector<Type>& given) {
      for (size_t i = 0; i < nulls.size(); ++i) rows.columns[nulls[i]].type = given[i];
      std::vector<Type> found;
      whole.clear();
      bare.clear();
      (void)detail::QueryAccess::Iterate(seed(), [&](const Query& working) {
        const auto planned = plan_last(working);
        RequireSameColumnCount(first, planned, op->pos);
        for (const auto i : nulls) {
          found.push_back(planned.columns[i].type);
          whole.push_back(IsWhole(planned.columns[i].type, planned.columns[i].whole));
          bare.push_back(planned.columns[i].untyped_null);
        }
        return working;
      }, false);
      return found;
    };
    // A NULL fits to whole numbers. A column stays whole until the last part gives it something else. That can change the
    // type of a division, and so of another column.
    const auto infer = [&] {
      for (const auto i : nulls) rows.columns[i].whole = true;
      for (;;) {
        auto types = TypesOfNulls(st, nulls.size(), plan);
        const auto depends = [](const Type& type) { return type.id() == TypeId::Decimal128 || type.is_nested(); };
        if (!types || std::ranges::none_of(*types, depends)) return types;
        (void)plan(*types);
        bool changed = false;
        for (size_t i = 0; i < nulls.size(); ++i)
          if (depends((*types)[i]) && !whole[i]) changed |= std::exchange(rows.columns[nulls[i]].whole, false);
        if (!changed) return types;
      }
    };
    std::optional<std::vector<Type>> types;
    std::optional<EngineError> error;
    std::exception_ptr as_thrown;
    try {
      types = infer();
    } catch (const EngineError& e) {
      error = e;
      as_thrown = std::current_exception();
    }
    st.statement.active.CheckHost();
    // Not in the handler, because one recursion can stand inside another. On Windows a handler runs on top of the
    // function that threw, and what it throws would add to the stack at each level.
    if (error) {
      // Every type gave this error. It can be about a NULL, such as a list function or a field of a struct, or
      // about something else.
      const std::string message = error->what(), folded = detail::FoldAscii(message);
      const auto field = std::ranges::find_if(nulls, [&](size_t i) {
        return folded.find("unknown column: " + detail::FoldAscii(names[i]) + ".") != std::string::npos;
      });
      const bool said = message.find(" as a NULL without a type") != std::string::npos;  // by a recursion inside this one
      if (said || (field == nulls.end() && error->code() != ErrorCode::Type)) std::rethrow_exception(as_thrown);
      std::string columns;
      for (const auto i : nulls)
        if (field == nulls.end() || i == *field) columns += (columns.empty() ? "'" : ", '") + names[i] + "'";
      const bool one = field != nulls.end() || nulls.size() == 1;
      throw EngineError(error->code(),
                        AddToMessage(message, (one ? ". Column " : ". Columns ") + columns + " of the recursive query '" + cte.name +
                                                  (one ? "' starts as a NULL without a type. If this is about it," :
                                                         "' start as a NULL without a type. If this is about one of them,") +
                                                  " write for example CAST(NULL AS TIMESTAMP)"));
    }
    if (!types)
      Fail(cte.pos, "column '" + names[nulls[0]] + "' of the recursive query '" + cte.name +
                        "' starts as a NULL without a type; write NULL::BIGINT, for example");
    for (size_t i = 0; i < nulls.size(); ++i) rows.columns[nulls[i]].type = (*types)[i];

    // A column is null in all rows if the last part makes a bare NULL of it from rows in which it is one. Several columns can need
    // each other for that. So first all are taken for null, and then only those that stay.
    always_null = nulls;
    for (bool changed = true; changed && !always_null.empty();) {
      for (const auto i : always_null) rows.columns[i].untyped_null = true;
      try {
        const PlansForGuess guard(st);
        (void)plan(*types);
      } catch (const EngineError&) {  // A bare NULL can be an error where one with a type is none.
        bare.assign(nulls.size(), false);
      }
      for (const auto i : always_null) rows.columns[i].untyped_null = false;
      st.statement.active.CheckHost();
      changed = std::erase_if(always_null, [&](size_t i) { return !bare[std::ranges::find(nulls, i) - nulls.begin()]; }) != 0;
    }
  }

  const bool nested = distinct && std::ranges::any_of(rows.columns, [](const auto& c) { return c.type.is_nested(); });
  bool recursive = false;
  std::optional<Relation> last;
  const auto step = [&](const Query& working) {
    last = plan_last(working);
    recursive = detail::QueryAccess::Reads(last->query, working);
    if (!recursive) return working;  // not used
    if (nested) Fail(op->pos, "a recursive UNION cannot compare lists, structs or maps; use UNION ALL", ErrorCode::Type);
    RequireSameColumnCount(first, *last, op->pos);
    std::vector<Expr> cast;
    for (size_t i = 0; i < rows.columns.size(); ++i) {
      auto& to = rows.columns[i];
      const auto& from = last->columns[i];
      if (to.untyped_null && !from.untyped_null) RecordParamTypeIndices(st, to.untyped_params, from.type);
      if (from.untyped_null && !to.untyped_null) RecordParamTypeIndices(st, from.untyped_params, to.type);
      const bool null = from.untyped_null || to.untyped_null;
      if (from.untyped_null && to.untyped_null) {
        st.types_depend = true;
        for (const auto param : from.untyped_params) AppendUniqueParam(to.untyped_params, param);
      }
      // An untyped column takes the type that is recorded here when the statement is planned to run.
      auto value = from.untyped_null ? RewriteUntypedNullExpr(BareNullOf(from), to.type) : null ? LitNull(to.type) : Col(from.physical);
      if (!null && !detail::SameValues(from.type, to.type)) {
        if (!CanStandFor(from.type, to.type))
          Fail(op->pos, "column '" + names[i] + "' of the recursive query '" + cte.name + "' is " + to.type.ToString() +
                            " in its first part and cannot be " + from.type.ToString() + " in its last", ErrorCode::Type);
        value = SqlCast(std::move(value), from.type, to.type, op->pos);
      }
      cast.push_back(std::move(value).Alias(to.physical));
    }
    return last->query.Select(std::move(cast));
  };
  const Query start = seed();
  rows.query = detail::QueryAccess::Iterate(start, step, distinct && !nested, EstimateCardinality(start));
  if (!recursive && levels.size() == 1)
    return CombineSetOp(st, *op, std::move(first), std::move(*last), ast.order_by, ast.limit, ast.offset);
  ctes.clear();
  if (!recursive) return PlanQuery(st, *cte.query);
  // Outside of the recursion, such a column has no type yet, as if a UNION ALL had put the rows together.
  for (const auto i : always_null) rows.columns[i].untyped_null = true;
  // The rounds can have needed another type for it than the one of a NULL, such as a text for x || NULL.
  if (std::ranges::any_of(always_null, [&](size_t i) { return rows.columns[i].type != Type::Int32; })) {
    std::vector<Expr> proj;
    for (auto& c : rows.columns) {
      proj.push_back((c.untyped_null ? RewriteUntypedNullExpr(BareNullOf(c), Type::Int32) : Col(c.physical)).Alias(c.physical));
      if (c.untyped_null) c.type = Type::Int32;
    }
    rows.query = rows.query.Select(std::move(proj));
  }
  for (const auto* level : std::views::reverse(levels)) {
    if (!level->order_by.empty())
      Fail(level->order_by[0].expr.pos, "ORDER BY for all rows of a recursive query is not supported; write ORDER BY where '" +
                                            cte.name + "' is read, or put the last part in parentheses to sort each round",
           ErrorCode::NotImplemented);
    // It ends the recursion, which goes on in the order of its rounds.
    if (level->limit || level->offset)
      rows.query = rows.query.Limit(level->limit.value_or(std::numeric_limits<uint64_t>::max() - level->offset), level->offset);
  }
  return rows;
}

}  // namespace

Relation PlanSelectForDomain(PlannerState& st, const SelectAst& sel, const std::vector<OrderAst>& order_by,
                             std::optional<uint64_t> limit, uint64_t offset, DomainRows& rows) {
  return PlanSelectQuery(st, sel, order_by, limit, offset, nullptr, &rows);
}

// Binds each expression once, so that several references share one Query node.
CteScope::CteScope(PlannerState& st, const std::vector<CteAst>& ctes) : st_(st) {
  if (ctes.empty()) return;
  st.cte_stack.push_back({});
  pushed_ = true;
  detail::WithCleanup([&] {
    for (const auto& cte : ctes) {
      const std::string folded = detail::FoldAscii(cte.name);
      for (const auto& existing : st.cte_stack.back()) {
        if (existing.folded_name == folded) Fail(cte.pos, "duplicate CTE name: " + cte.name);
      }
      st.planned_ctes.push_back(&cte);
      const struct Planned {
        std::vector<const CteAst*>& ctes;
        ~Planned() { ctes.pop_back(); }
      } planned{st.planned_ctes};
      auto entry = MakeCteEntry(cte, cte.recursive ? PlanRecursiveCte(st, cte) : PlanQuery(st, *cte.query));
      st.cte_stack.back().push_back(std::move(entry));
    }
  }, [&] { st.cte_stack.pop_back(); });
}

CteScope::~CteScope() {
  if (pushed_) st_.cte_stack.pop_back();
}

Relation PlanQuery(PlannerState& st, const QueryAst& ast, const Relation* aggregate_parent) {
  detail::CheckStack(ast.nesting);
  const CteScope ctes(st, ast.ctes);

  if (const auto* sel = std::get_if<SelectAst>(&ast.body)) {
    return PlanSelectQuery(st, *sel, ast.order_by, ast.limit, ast.offset, aggregate_parent);
  }
  if (const auto* setop = std::get_if<SetOpAst>(&ast.body)) {
    Relation left = PlanQuery(st, *setop->left);
    Relation right = PlanQuery(st, *setop->right);
    return CombineSetOp(st, *setop, std::move(left), std::move(right), ast.order_by, ast.limit, ast.offset);
  }
  const auto& vals = std::get<ValuesAst>(ast.body);
  Relation rel = PlanValues(st, vals.rows, vals.pos, &vals == st.insert_values ? &st.insert_value_types : nullptr);
  // Rename physicals to col1..colN for standalone VALUES output.
  std::vector<Expr> proj;
  for (auto& c : rel.columns) {
    proj.push_back(Col(c.physical).Alias(c.name));
    c.physical = c.name;
  }
  Query q = rel.query.Select(std::move(proj));
  if (!ast.order_by.empty()) {
    std::vector<SortKey> keys;
    for (const auto& o : ExpandOrderByAll(ast.order_by, rel.columns.size())) {
      if (o.expr.kind == ExprKind::Number && !o.expr.flag) {
        const int64_t idx = ParseSqlInt64(o.expr.text, o.expr.pos);
        if (idx < 1 || static_cast<uint64_t>(idx) > rel.columns.size()) Fail(o.expr.pos, "ORDER BY position out of range");
        keys.push_back({rel.columns[static_cast<size_t>(idx - 1)].physical, o.descending, o.nulls_first});
      } else {
        RefuseOuterRead(st, o.expr, rel.columns);
        const auto* c = ResolveColumn(rel.columns, o.expr.qualifier, o.expr.text, o.expr.pos);
        keys.push_back({c->physical, o.descending, o.nulls_first});
      }
    }
    q = q.Sort(std::move(keys));
  }
  if (ast.limit || ast.offset > 0) {
    const uint64_t lim = ast.limit ? *ast.limit : (std::numeric_limits<uint64_t>::max() - ast.offset);
    q = q.Limit(lim, ast.offset);
  }
  return {std::move(q), std::move(rel.columns)};
}

// ============================================================================
// Top-level Statement Planning & Execution
// ============================================================================

namespace {

Table BuildShowTables(PlannerState& st, const ShowTablesAst& show) {
  auto format_local = [&](std::optional<std::string_view> schema_filter) {
    auto entries = st.session.ListTables();
    std::vector<std::vector<std::string>> rows;
    rows.reserve(entries.size());
    const std::string folded_schema = schema_filter ? detail::FoldAscii(*schema_filter) : std::string{};
    for (const auto& e : entries) {
      if (schema_filter && detail::FoldAscii(e.schema) != folded_schema) continue;
      rows.push_back({e.catalog, e.schema, e.name, e.kind == CatalogObjectKind::View ? "VIEW" : "TABLE"});
    }
    return MakeUtf8Table({"catalog", "schema", "name", "kind"}, std::move(rows));
  };
  if (show.scope_first.empty()) return format_local(std::nullopt);

  const auto folded_first = detail::FoldAscii(show.scope_first);
  const auto folded_default = detail::FoldAscii(st.catalog.main_catalog->default_catalog());
  auto list_host = [&](const std::shared_ptr<const detail::RegisteredCatalog>& entry,
                       std::optional<std::string> schema_filter) {
    if (!entry->catalog->SupportsListing()) {
      Fail(show.pos, "catalog '" + entry->name + "' does not support listing tables", ErrorCode::NotImplemented);
    }
    if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(entry->name.data()), entry->name.size())) {
      Fail(show.pos, "catalog returned invalid UTF-8 in catalog name");
    }
    std::vector<std::vector<std::string>> rows;
    CatalogListFilter filter;
    filter.schema = std::move(schema_filter);
    WithHostListing(st, entry->catalog, entry->name, show.pos,
                    [&](const BindContext& ctx, CatalogTransaction* tx) {
      const auto emit = [&](std::span<const CatalogTableInfo> batch) -> bool {
        st.statement.Check();
        for (const auto& info : batch) {
          if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(info.schema.data()), info.schema.size())) {
            Fail(show.pos, "catalog returned invalid UTF-8 in schema name");
          }
          if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(info.name.data()), info.name.size())) {
            Fail(show.pos, "catalog returned invalid UTF-8 in table name");
          }
          rows.push_back({entry->name, info.schema, info.name,
                          info.kind == CatalogObjectKind::View ? "VIEW" : "TABLE"});
        }
        return true;
      };
      if (tx) tx->ListTables(ctx, filter, emit);
      else entry->catalog->ListTables(ctx, filter, emit);
    });
    return MakeUtf8Table({"catalog", "schema", "name", "kind"}, std::move(rows));
  };

  if (!show.scope_second.empty()) {
    if (folded_first == folded_default) return format_local(show.scope_second);
    if (!st.catalog.only_listed) {
      if (auto entry = HostEntryForListing(st, show.scope_first, show.scope_first, show.pos); entry && entry->catalog) {
        return list_host(entry, show.scope_second);
      }
    }
    Fail(show.pos, "unknown catalog: " + show.scope_first);
  }

  if (folded_first == folded_default) return format_local(std::nullopt);
  if (!st.catalog.only_listed) {
    if (auto entry = HostEntryForListing(st, show.scope_first, show.scope_first, show.pos); entry && entry->catalog) {
      return list_host(entry, std::nullopt);
    }
  }
  if (folded_first == detail::FoldAscii(st.catalog.main_catalog->default_schema()) ||
      folded_first == detail::FoldAscii(st.catalog.temp_catalog->default_schema())) {
    return format_local(show.scope_first);
  }
  // Check if any local object lives in a custom schema with this name.
  for (const auto& [key, _] : *st.catalog.main) {
    if (key.first == folded_first) return format_local(show.scope_first);
  }
  Fail(show.pos, "unknown catalog or schema: " + show.scope_first);
}

// `key` lists the physical columns of a described table's declared primary key.
Table BuildDescribe(const Relation& rel, const std::vector<std::string>& key = {}) {
  const auto& fields = rel.query.schema().fields;
  std::vector<std::vector<std::string>> rows;
  rows.reserve(rel.columns.size());
  for (const auto& c : rel.columns) {
    if (c.hidden) continue;
    bool nullable = c.nullable;
    if (!c.unreadable) {
      for (const auto& f : fields) {
        if (f.name == c.physical) nullable = f.nullable;
      }
    }
    const bool in_key = std::ranges::find(key, c.physical) != key.end();
    rows.push_back({c.name, c.unreadable ? c.unreadable->type + " (cannot be read)" : c.type.ToString(), nullable ? "YES" : "NO", in_key ? "PRI" : ""});
  }
  return MakeUtf8Table({"column_name", "column_type", "null", "key"}, std::move(rows));
}

std::string FormatProfileSummary(const std::optional<QueryProfile>& prof) {
  if (!prof) return "";
  return "\nExecution Profile:\n" + prof->Summary();
}

TableResolver CachedResolver(const TableResolver& resolver) {
  if (!resolver) return {};
  auto cache = std::make_shared<std::map<std::string, std::optional<Query>>>();
  return [&resolver, cache](std::string_view name) -> std::optional<Query> {
    std::string key(name);
    if (auto it = cache->find(key); it != cache->end()) return it->second;
    auto resolved = resolver(name);
    auto [it, _] = cache->emplace(std::move(key), std::move(resolved));
    return it->second;
  };
}

}  // namespace

static HostAggregateNames HostAggregatesOf(const Session& session) {
  return NamesOf(detail::CatalogAccess::Get(session)->Aggregates());
}

// The value is needed before the rest is planned, so the expression may read nothing.
static void RequireConstantLimit(const ExprAst& ast, const char* clause) {
  detail::CheckStack(ast.nesting);
  if (ast.subquery) Fail(ast.pos, "a subquery after " + std::string(clause) + " is not supported", ErrorCode::NotImplemented);
  const auto name = detail::FoldAscii(ast.text);
  if (ast.kind == ExprKind::Column && name != "current_date" && name != "current_timestamp" && name != "localtimestamp")
    Fail(ast.pos, std::string(clause) + " cannot read a column: " + ast.text);
  for (const auto& arg : ast.args) RequireConstantLimit(arg, clause);
}

static BoundVal BindLimit(PlannerState& st, const OpenLimit& limit) {
  RequireConstantLimit(*limit.value, limit.clause);
  RefuseHostCalls(st, *limit.value, limit.clause);
  return BindExpr(st, *limit.value, {}, nullptr, nullptr, Type::Int64);
}

// Nothing for NULL.
static std::optional<uint64_t> ValueOfLimit(PlannerState& st, const OpenLimit& limit) {
  const auto& ast = *limit.value;
  const auto unknown_before = st.param_refs_seen;
  auto bound = BindLimit(st, limit);
  if (detail::ExprAccess::Get(bound.expr).op == detail::Op::TypedNull) return {};
  // What is in a NULL can still fail: [NULL][1 % 0].
  if (bound.is_untyped_null) bound.expr = RewriteUntypedNullExpr(std::move(bound.expr), bound.type = Type::Int64);
  const auto refuse = [&](const std::string& given, ErrorCode code) {
    Fail(ast.pos, (ast.kind == ExprKind::Param ? "parameter $" + std::to_string(ast.param_index) : std::string("the number")) + " after " + limit.clause +
                      " must be a whole number from 0 on, not " + given, code);
  };
  // A parameter without a value yet says nothing about the number.
  const bool computed = st.param_refs_seen == unknown_before && !bound.type.is_nested();
  const auto value = computed ? FoldConstant(st.session, bound.expr, bound.type) : std::nullopt;
  if (computed && !value) return {};  // NULL, of any type
  if (!bound.type.integer_bits()) refuse("a value of type " + bound.type.ToString(), ErrorCode::Type);
  if (!computed) return {};
  const auto number = detail::ExprAccess::Get(*value).value;
  if (!bound.type.is_unsigned_integer() && number < 0) refuse(std::to_string(number), ErrorCode::Invalid);
  return static_cast<uint64_t>(number);
}

std::optional<StatementAst> WithLimits(StatementState& statement, const Session& session, const StatementAst& stmt,
                                       const std::vector<BoundParam>& params) {
  if (stmt.open_limits.empty()) return {};
  const std::map<std::string, Query> no_tables;
  PlannerState st{session, statement, no_tables, params};
  LimitValues limits;
  for (const auto& limit : stmt.open_limits) limits.push_back(ValueOfLimit(st, limit));
  return ParseAgain(stmt, NamesOf(statement.catalog.aggregates), limits);
}

// Before there is a state to plan with. An expression can have now() in it, so the rest of the statement has to get the same `time_us`.
// Inside of another statement it has the time of that one anyway, unless it writes to a host: see ReadAlone().
static std::optional<StatementAst> WithLimits(const detail::ActiveStatement& active, const Session& session, const StatementAst& stmt,
                                              const std::vector<BoundParam>& params, std::optional<int64_t>& time_us) {
  if (stmt.open_limits.empty()) return {};
  const bool inside = active.Reads() != nullptr;
  StatementState statement(active, &stmt, time_us);
  if (!inside) time_us = statement.time_us;
  return WithLimits(statement, session, stmt, params);
}

namespace {
Query PlanAs(const detail::ActiveStatement& active, const Session& session, const StatementAst& stmt,
             const std::map<std::string, Query>& tables, const std::vector<BoundParam>& params,
             const TableResolver& resolver, std::optional<int64_t> statement_time_us) {
  StatementState statement(active, &stmt, statement_time_us);
  const auto cached = CachedResolver(resolver);
  PlannerState st{session, statement, tables, params};
  st.table_resolver = cached ? &cached : nullptr;
  if (const auto* q = std::get_if<QueryAst>(&stmt.body)) {
    return PlanQuery(st, *q).query;
  }
  if (const auto* ex = std::get_if<ExplainAst>(&stmt.body)) {
    if (ex->analyze) {
      Fail(ex->pos, "sql() plans a query and does not run it. Pass EXPLAIN ANALYZE to execute()", ErrorCode::Invalid);
    }
    Query planned = PlanQuery(st, *ex->query).query;
    Table t = MakeUtf8Table({"plan"}, {{planned.Explain()}});
    return session.FromTable(std::move(t));
  }
  if (const auto* show = std::get_if<ShowTablesAst>(&stmt.body)) {
    return session.FromTable(BuildShowTables(st, *show));
  }
  if (const auto* desc = std::get_if<DescribeAst>(&stmt.body)) {
    if (desc->query) {
      return session.FromTable(BuildDescribe(PlanQuery(st, *desc->query)));
    } else {
      TableRefAst ref;
      ref.kind = TableRefKind::Table;
      ref.pos = desc->pos;
      ref.catalog = desc->catalog;
      ref.schema = desc->schema;
      ref.name = desc->name;
      const auto table = ResolveNamedTable(st, ref);
      // One table reference carries at most its own declared key.
      return session.FromTable(BuildDescribe(table, table.keys.empty() ? std::vector<std::string>{} : table.keys[0].key));
    }
  }
  throw EngineError(ErrorCode::Invalid, "sql() plans a query and does not run it. Pass statements such as CREATE, INSERT and COPY to execute()");
}
}  // namespace

Query PlanStatement(const Session& session, const StatementAst& stmt,
                    const std::map<std::string, Query>& tables,
                    const std::vector<BoundParam>& params,
                    const TableResolver& resolver,
                    std::optional<int64_t> statement_time_us) {
  return detail::ActiveStatement::Plan(session, [&](const detail::ActiveStatement& statement) {
    const auto limited = WithLimits(statement, session, stmt, params, statement_time_us);
    return PlanAs(statement, session, limited ? *limited : stmt, tables, params, resolver, statement_time_us);
  });
}

namespace {
std::vector<std::optional<Type>> PlanForTypesAs(
    StatementState& statement, const Session& session, const StatementAst& stmt,
    const std::map<std::string, Query>& tables,
    const std::vector<BoundParam>& params,
    const std::vector<std::optional<BoundParam>>* known_params, const TableResolver* resolver = nullptr, bool* stopped = nullptr);

BoundParam ToParam(const Value& value) {
  BoundParam param;
  param.type = value.type();
  param.is_null = value.is_null();
  if (param.is_null) return param;
  if (param.type == Type::Boolean) param.bool_val = value.as_bool();
  else if (param.type.is_unsigned_integer()) param.uint_val = value.as_uint64();
  else if (param.type == Type::Float32) param.float32_val = static_cast<float>(value.as_double());
  else if (param.type == Type::Float64) param.float_val = value.as_double();
  else if (param.type.has_byte_offsets()) param.text_val = value.as_string();
  else if (param.type.id() == TypeId::Decimal128) param.decimal_str = detail::DecimalString(detail::ValueAccess::Decimal(value), param.type.scale());
  else param.int_val = value.as_int64();
  return param;
}

void InferNullTypesAs(const detail::ActiveStatement& active, const Session& session, const StatementAst& stmt,
                      const std::map<std::string, Query>& tables, const TableResolver* resolver,
                      const std::vector<bool>& untyped, std::vector<BoundParam>& params) {
  // The others are known: read_parquet(?) needs its path before anything can have a type.
  std::vector<std::optional<BoundParam>> known(params.size());
  for (size_t i = 0; i < params.size(); ++i) if (!untyped[i]) known[i] = params[i];
  const auto typed = [&](const std::vector<std::optional<Type>>& types) {
    auto with = params;
    for (size_t i = 0; i < with.size(); ++i)
      if (untyped[i]) with[i].type = i < types.size() && types[i] ? *types[i] : Type(Type::Int32);
    return with;
  };
  bool stopped = false;
  StatementState statement(active, &stmt);
  auto found = typed(PlanForTypesAs(statement, session, stmt, tables, {}, &known, resolver, &stopped));
  if (stopped) {
    // A few correct statements come here too, and work with INTEGER. If this one does not, there is a mistake in it, which is
    // reported when it is planned with all values. The types from the part before the mistake let that plan get as far. With
    // INTEGER it would complain about a parameter that is fine.
    try {
      StatementState again(active, &stmt);
      auto integers = typed({});
      (void)PlanForTypesAs(again, session, stmt, tables, integers, &known, resolver);
      found = std::move(integers);
    } catch (const EngineError& error) {
      if (error.code() == ErrorCode::Cancelled) throw;
    }
  }
  params = std::move(found);
}

std::vector<BoundParam> BindValues(const detail::ActiveStatement& active, const Session& session, const StatementAst& stmt,
                                   const std::map<std::string, Query>& tables, const TableResolver& resolver, const ParamValues& values) {
  // Without any value, the error at the first parameter says more.
  if (values.empty()) return {};
  if (values.size() != stmt.param_count)
    throw EngineError(ErrorCode::Invalid, "the number of parameters in the statement is " + std::to_string(stmt.param_count) +
                                              ", but the number of values for them is " + std::to_string(values.size()));
  std::vector<BoundParam> params;
  std::vector<bool> untyped;
  for (const auto& value : values) {
    params.push_back(value ? ToParam(*value) : BoundParam{});
    untyped.push_back(!value);
  }
  if (std::ranges::find(untyped, true) != untyped.end())
    InferNullTypesAs(active, session, stmt, tables, resolver ? &resolver : nullptr, untyped, params);
  return params;
}
}  // namespace

void InferNullTypes(const Session& session, const StatementAst& stmt, const std::vector<bool>& untyped,
                    std::vector<BoundParam>& params) {
  detail::ActiveStatement::Plan(session, [&](const detail::ActiveStatement& active) {
    InferNullTypesAs(active, session, stmt, {}, nullptr, untyped, params);
    return 0;
  });
}

Query PlanText(const Session& session, std::string_view text, const std::map<std::string, Query>& tables,
               const TableResolver& resolver, const ParamValues& params) {
  return detail::ActiveStatement::Plan(session, [&](const detail::ActiveStatement& statement) {
    const auto parsed = ParseStatement(text, HostAggregatesOf(session));
    // One for the types and the plan: a reader that the caller has can be opened once.
    const auto cached = CachedResolver(resolver);
    const auto bound = BindValues(statement, session, parsed, tables, cached, params);
    std::optional<int64_t> time_us;
    const auto limited = WithLimits(statement, session, parsed, bound, time_us);
    return PlanAs(statement, session, limited ? *limited : parsed, tables, bound, cached, time_us);
  });
}

[[noreturn]] void RefuseWrite(const detail::SessionCatalog& cat, const std::string& catalog, Position pos) {
  Fail(pos, (cat.Snapshot().FindHost(catalog) ? "only INSERT, UPDATE, DELETE, CREATE TABLE and DROP TABLE can write to a catalog of the application: "
                                              : "unknown catalog: ") + catalog);
}

// Resolves a DDL target to (catalog, schema). Unknown catalogs and schemas fail
// before any mutation; schema "temp" selects the temporary catalog.
DdlTarget ResolveDdlTarget(const detail::SessionCatalog& cat, const std::string& catalog, const std::string& schema,
                           bool temporary, Position pos) {
  const auto folded_catalog = detail::FoldAscii(catalog);
  const auto folded_schema = detail::FoldAscii(schema);
  if (!catalog.empty() && folded_catalog != detail::FoldAscii(cat.database->default_catalog()))
    RefuseWrite(cat, catalog, pos);
  if (folded_schema == "information_schema") {
    Fail(pos, "information_schema is read-only");
  }
  if (folded_schema == "temp") return {cat.temp, "temp", true};
  if (temporary) {
    if (!schema.empty()) Fail(pos, "temporary objects cannot name schema: " + schema);
    return {cat.temp, "temp", true};
  }
  if (!schema.empty() && folded_schema != detail::FoldAscii(cat.database->default_schema())) {
    Fail(pos, "unknown schema: " + schema);
  }
  return {cat.database, cat.database->default_schema(), false};
}


// --- INSERT ---------------------------------------------------------------

ExprAst CastTo(ExprAst value, const Type& type, Position pos) {
  auto cast = Node(ExprKind::Cast, pos, type.ToString());
  cast.resolved_type = std::make_shared<const Type>(type);
  cast.ast_depth = value.ast_depth + 1;
  cast.args.push_back(std::move(value));
  SetNesting(cast);
  return cast;
}

// The SELECT item that gives output column `column` of `columns`, where its place is
// certain. A star stands for any number of columns, and none if EXCLUDE removes them
// all, so only items before the first star and after the last one have one.
const ExprAst* ItemForColumn(const SelectAst& select, size_t column, size_t columns) {
  const auto is_star = [](const SelectItemAst& it) { return it.expr.kind == ExprKind::Star; };
  const auto& items = select.items;
  const auto before = static_cast<size_t>(std::ranges::find_if(items, is_star) - items.begin());
  if (column < before) return &items[column].expr;
  const auto after = static_cast<size_t>(std::find_if(items.rbegin(), items.rend(), is_star) - items.rbegin());
  const size_t from_end = columns - column;
  return from_end <= after ? &items[items.size() - from_end].expr : nullptr;
}

// SELECT <each table column> FROM (source) AS src(c0, ..., cN): listed columns take their
// source value cast to the column type (SQL CAST), others a typed NULL. The source is
// copied, never modified, so a prepared statement can run again. Two cases convert
// before the cast would see a generic type:
// - VALUES rows bind each value with its column's type (PlannerState::insert_values);
// - in a plain SELECT, a NULL, string or parameter item is cast where the outer query
//   reads it. Such an item is the same in every row, so DISTINCT and GROUP BY in the
//   source are unaffected.
// Set operations combine their arms first and convert after, as in PostgreSQL.
QueryAst InsertQuery(const QueryAst& source, const Schema& table, const std::vector<std::optional<size_t>>& source_of,
                     size_t source_count, Position pos) {
  auto inner = std::make_shared<QueryAst>(source);
  const auto* select = std::get_if<SelectAst>(&inner->body);
  const auto item_of = [&](size_t j) { return select ? ItemForColumn(*select, j, source_count) : nullptr; };
  const auto constant_item = [&](size_t j) -> const ExprAst* {
    if (!select || !select->grouping_sets.empty()) return nullptr;
    const ExprAst* expr = item_of(j);
    const bool constant = expr && (expr->kind == ExprKind::Null || expr->kind == ExprKind::String ||
                                   expr->kind == ExprKind::Param);
    return constant ? expr : nullptr;
  };

  auto from = std::make_shared<TableRefAst>();
  from->kind = TableRefKind::Subquery;
  from->pos = pos;
  from->alias = "__insert_source";
  from->subquery = inner;
  for (size_t j = 0; j < source_count; ++j) from->column_aliases.push_back("__insert_c" + std::to_string(j));
  from->ast_depth = inner->ast_depth + 1;
  SetNesting(*from);

  SelectAst outer_select;
  outer_select.pos = pos;
  outer_select.from = from;
  for (size_t i = 0; i < table.fields.size(); ++i) {
    SelectItemAst item;
    item.alias = table.fields[i].name;
    ExprAst value;
    if (!source_of[i]) {
      value.pos = pos;  // an unlisted column: NULL
    } else if (const auto* constant = constant_item(*source_of[i])) {
      value = *constant;
    } else {
      value.kind = ExprKind::Column;
      value.pos = pos;
      value.text = "__insert_c" + std::to_string(*source_of[i]);
    }
    const auto* written = source_of[i] ? item_of(*source_of[i]) : nullptr;
    item.expr = CastTo(std::move(value), table.fields[i].type, written ? written->pos : pos);
    outer_select.items.push_back(std::move(item));
  }
  QueryAst outer;
  outer.pos = pos;
  outer.body = std::move(outer_select);
  outer.ast_depth = from->ast_depth + 2;
  SetNesting(outer);
  return outer;
}

StoredTable ResolveStoredTable(const detail::SessionCatalog& cat, const detail::CatalogSnapshot& snapshot,
                               const std::string& catalog, const std::string& schema, const std::string& name,
                               std::string_view verb, Position pos) {
  DdlTarget target = ResolveDdlTarget(cat, catalog, schema, false, pos);
  if (catalog.empty() && schema.empty() && snapshot.FindTemp(name)) target = {cat.temp, "temp", true};
  const auto object = target.db->Find(target.temporary ? snapshot.temp : snapshot.main, target.schema, name);
  if (!object) Fail(pos, "table does not exist: " + name);
  const auto* stored = std::get_if<detail::TableCatalogEntry>(&object->payload);
  if (!stored) Fail(pos, "cannot " + std::string(verb) + " " + name + ": it is not a stored table");
  // The new rows would be without the column.
  if (stored->unread) Fail(pos, "cannot " + std::string(verb) + " " + name + ": " + stored->unread->front().why, ErrorCode::NotImplemented);
  return {std::move(target), stored->table, object->version, stored->scan};
}

void PublishRewrite(detail::SessionCatalog& cat, const StoredTable& stored, const std::string& name, Table rows,
                    const std::function<bool()>& cancelled, Position pos) {
  using Status = detail::DatabaseCatalog::RewriteStatus;
  switch (cat.Rewrite(*stored.target.db, stored.target.schema, name, stored.version, std::move(rows), cancelled)) {
    case Status::Ok: return;
    case Status::Cancelled: detail::ThrowCancelled();
    case Status::Changed: Fail(pos, "table " + name + " changed while it was being rewritten; run the statement again");
  }
}

size_t StoredColumn(const Schema& schema, const std::string& name, std::vector<bool>& taken, std::string_view verb,
                    Position pos) {
  const auto folded = detail::FoldAscii(name);
  const auto named = [&](const Field& f) { return detail::FoldAscii(f.name) == folded; };
  const auto field = std::ranges::find_if(schema.fields, named);
  const auto place = static_cast<size_t>(field - schema.fields.begin());
  if (field == schema.fields.end()) Fail(pos, "unknown column in " + std::string(verb) + ": " + name);
  // Arrow data can have names that differ only in case.
  if (std::any_of(field + 1, schema.fields.end(), named)) Fail(pos, "ambiguous column in " + std::string(verb) + ": " + name);
  if (taken[place])
    Fail(pos, std::string("column ") + (verb == "UPDATE" ? "assigned" : "listed") + " twice in " + std::string(verb) + ": " + name);
  taken[place] = true;
  return place;
}

QueryAst SelectFrom(std::shared_ptr<TableRefAst> from, std::vector<SelectItemAst> items, std::optional<ExprAst> where,
                    Position pos) {
  SelectAst select;
  select.pos = pos;
  uint32_t depth = from->ast_depth;
  for (const auto& item : items) depth = std::max(depth, item.expr.ast_depth);
  if (where) depth = std::max(depth, where->ast_depth);
  select.from = std::move(from);
  select.items = std::move(items);
  select.where = std::move(where);
  QueryAst query;
  query.pos = pos;
  query.body = std::move(select);
  query.ast_depth = depth + 2;
  SetNesting(query);
  return query;
}

struct PreparedInsert {
  DdlTarget target;             // unless StatementState::write is set
  Schema schema;                // of the rows. For a table of the session, that of the table
  std::vector<size_t> columns;  // which ones of the table these are
  Query query;                  // the rows, cast from the INSERT's source
};

// What a statement writes to a catalog of the host. Null if it names none of these. `verb` is for errors.
HostWrite* WriteOf(PlannerState& st, std::string_view verb, const std::string& catalog, const std::string& schema,
                   const std::string& table, Position pos) {
  const auto host = catalog.empty() ? nullptr : st.statement.catalog.FindHost(catalog);
  if (!host) return nullptr;
  auto& write = st.statement.write;
  if (write) return write.get();
  detail::CheckStack();  // The host can run another statement like this to find its answer.
  st.statement.ReadAlone();
  auto transaction = ReadOf(st, host, catalog + "." + schema + "." + table, pos).transaction;
  write = std::make_unique<HostWrite>(st.statement.active, host, std::move(transaction), std::string(verb), catalog, schema, table, pos);
  return write.get();
}

// What an UPDATE or DELETE gives to a catalog of the host.
struct HostChanges {
  HostWrite& write;
  std::vector<size_t> columns;  // of WriteRequest
  std::vector<size_t> given;    // whose values the rows have
  Schema schema;                // of the rows

  // Nothing for any other statement, or if the table is in no such catalog.
  static std::optional<HostChanges> Of(PlannerState& st, const StatementAst& stmt) {
    const auto s = AsChanging(stmt);
    if (!s || std::holds_alternative<MergeAst>(stmt.body)) return {};
    auto* const write = WriteOf(st, s->verb, s->catalog, s->schema, s->name, s->pos);
    if (!write) return {};
    const auto* up = std::get_if<UpdateAst>(&stmt.body);
    write->Resolve(up ? WriteKind::Update : WriteKind::Delete);
    HostChanges out{*write, {}, {}, {}};
    const Schema& table = write->schema();
    const Schema rows = write->rows().schema();
    if (up) out.columns = out.given = ColumnsOf(*up, table);
    if (up && write->whole_rows()) {
      out.given.resize(table.fields.size());
      std::iota(out.given.begin(), out.given.end(), size_t{0});
    }
    out.schema.fields.assign(rows.fields.begin() + static_cast<ptrdiff_t>(table.fields.size()), rows.fields.end());
    for (const auto column : out.given) out.schema.fields.push_back(table.fields[column]);
    return out;
  }
  Query Plan(PlannerState& st, const StatementAst& stmt) const {
    st.rewrite_source = write.rows();
    return PlanChangesOfHost(st, stmt, write.schema(), given);
  }
};

// Resolves an INSERT's table and plans its rows in `st`. Unqualified names resolve
// as queries do: a temporary table shadows a main one.
PreparedInsert PrepareInsert(const detail::SessionCatalog& cat, PlannerState& st, const InsertAst& ins) {
  DdlTarget target;
  Schema schema;
  auto* const host = WriteOf(st, "INSERT into", ins.catalog, ins.schema, ins.name, ins.pos);
  if (host) {
    host->Resolve(WriteKind::Insert);
    schema = host->schema();
  } else {
    // INSERT appends, so the version does not matter. The catalog checks the schema when it publishes.
    auto stored = ResolveStoredTable(cat, st.statement.catalog, ins.catalog, ins.schema, ins.name, "INSERT into", ins.pos);
    target = std::move(stored.target);
    schema = stored.table.schema();
  }

  std::vector<std::optional<size_t>> source_of(schema.fields.size());
  size_t source_count = schema.fields.size();
  if (ins.columns.empty()) {
    for (size_t i = 0; i < source_of.size(); ++i) source_of[i] = i;
  } else {
    source_count = ins.columns.size();
    std::vector<bool> listed(schema.fields.size());
    for (size_t j = 0; j < ins.columns.size(); ++j)
      source_of[StoredColumn(schema, ins.columns[j], listed, "INSERT", ins.pos)] = j;
  }
  std::vector<size_t> columns;
  if (host) {
    columns = host->Filled(source_of);
    schema.fields.clear();
    for (const auto column : columns) schema.fields.push_back(host->schema().fields[column]);
    std::erase(source_of, std::nullopt);
  }
  // Checked first so a count mismatch is reported as such, not as an alias error. VALUES
  // rows and star-free select lists give their width without planning, so their values
  // need not share a type before each is cast to its column.
  size_t produced = 0;
  const auto* values = std::get_if<ValuesAst>(&ins.query->body);
  const auto* select = std::get_if<SelectAst>(&ins.query->body);
  if (values && !values->rows.empty()) {
    produced = values->rows.front().size();
    for (const auto& row : values->rows)
      if (row.size() != produced) Fail(ins.pos, "VALUES rows have different numbers of columns");
  } else if (select && std::none_of(select->items.begin(), select->items.end(),
                                    [](const SelectItemAst& item) { return item.expr.kind == ExprKind::Star; })) {
    produced = select->items.size();
  } else {
    std::vector<std::vector<Type>>* inferred = std::exchange(st.inferred_params, nullptr);
    PlannerState probe{st.session, st.statement, st.per_call_tables, st.params, st.catalog};
    probe.table_resolver = st.table_resolver;
    probe.ends_at_unknown = st.ends_at_unknown;
    probe.inferring_types = st.inferring_types;
    std::vector<std::vector<Type>> discard(inferred ? inferred->size() : 0);
    if (inferred) {
      probe.inferred_params = &discard;
      probe.placeholder_type = st.placeholder_type;
      probe.known_params = st.known_params;
    }
    try {
      produced = PlanQuery(probe, *ins.query).query.schema().fields.size();
    } catch (const UnboundTableParam&) {
      st.inferred_params = inferred;
      if (inferred) {
        for (size_t i = 0; i < inferred->size(); ++i) {
          for (const Type& t : discard[i]) RecordParamTypeIndices(st, {i}, t);
        }
      }
      throw;
    }
    st.inferred_params = inferred;
  }
  if (produced != source_count)
    Fail(ins.pos, "INSERT has " + std::to_string(source_count) + " target columns but its query returns " +
                      std::to_string(produced));
  QueryAst rows = InsertQuery(*ins.query, schema, source_of, source_count, ins.pos);
  const auto& copied = *std::get<SelectAst>(rows.body).from->subquery;
  // VALUES take their column types unless the source orders them: converting first
  // would change ORDER BY (numbers sorted as text). LIMIT and OFFSET alone select by
  // position, which conversion does not change.
  const bool reorders = !copied.order_by.empty();
  if (const auto* values = std::get_if<ValuesAst>(&copied.body); values && !reorders) {
    st.insert_values = values;
    st.insert_value_types.assign(source_count, Type::Int32);
    for (size_t i = 0; i < source_of.size(); ++i)
      if (source_of[i]) st.insert_value_types[*source_of[i]] = schema.fields[i].type;
  }
  // A parameter selected directly takes its column's type unless a use elsewhere in
  // the source (a predicate, say) requires another.
  std::vector<std::pair<size_t, Type>> param_items;
  if (const auto* select = std::get_if<SelectAst>(&copied.body); select && st.inferred_params) {
    for (size_t i = 0; i < source_of.size(); ++i) {
      if (!source_of[i]) continue;
      const ExprAst* expr = ItemForColumn(*select, *source_of[i], source_count);
      if (!expr || expr->kind != ExprKind::Param) continue;
      const auto index = static_cast<size_t>(expr->param_index - 1);
      if (index >= st.inferred_params->size()) continue;
      param_items.emplace_back(index, schema.fields[i].type);
    }
  }
  if (st.inferred_params && st.params.empty() && !st.inferred_params->empty()) {
    // Record direct SELECT ? -> destination column types (Tier 2) before planning the
    // source query so an UnboundTableParam (e.g. read_parquet(?)) preserves them while
    // still letting Tier 1 source-expression constraints take precedence.
    if (st.inferred_insert_types.size() < st.inferred_params->size()) {
      st.inferred_insert_types.resize(st.inferred_params->size());
    }
    auto record_insert_type = [&](size_t index, const Type& t) {
      if (index < st.inferred_insert_types.size() && !st.inferred_insert_types[index]) {
        st.inferred_insert_types[index] = t;
      }
    };
    for (const auto& [index, type] : param_items) record_insert_type(index, type);
    // Plan the source query directly so Tier 1 source constraints stay separate from
    // Tier 2 INSERT destination column types.
    Relation src = PlanQuery(st, copied);
    st.insert_values = nullptr;
    for (size_t i = 0; i < source_of.size(); ++i) {
      if (!source_of[i] || *source_of[i] >= src.columns.size()) continue;
      const auto& col = src.columns[*source_of[i]];
      if (col.untyped_null) {
        for (size_t idx : col.untyped_params) record_insert_type(idx, schema.fields[i].type);
      }
    }
    return {std::move(target), std::move(schema), std::move(columns), std::move(src.query)};
  }
  Query query = PlanQuery(st, rows).query;
  st.insert_values = nullptr;
  return {std::move(target), std::move(schema), std::move(columns), std::move(query)};
}

detail::SessionCatalog::Existing PutMode(bool or_replace, bool if_not_exists) {
  using Existing = detail::SessionCatalog::Existing;
  return or_replace ? Existing::Replace : if_not_exists ? Existing::Skip : Existing::Fail;
}

// The schema a statement on an existing object names: "temp", the main schema, or
// "" for whichever of the two holds the name. Unknown catalogs and schemas fail.
std::string VisibleSchema(const detail::SessionCatalog& cat, const std::string& catalog, const std::string& schema,
                          Position pos) {
  const auto folded_catalog = detail::FoldAscii(catalog);
  if (!catalog.empty() && folded_catalog != detail::FoldAscii(cat.database->default_catalog()))
    RefuseWrite(cat, catalog, pos);
  const auto folded_schema = detail::FoldAscii(schema);
  if (folded_schema == "information_schema") {
    Fail(pos, "information_schema is read-only");
  }
  const bool temp_only = folded_schema == "temp";
  const bool main_only = !schema.empty() && !temp_only;
  if (main_only && folded_schema != detail::FoldAscii(cat.database->default_schema())) {
    Fail(pos, "unknown schema: " + schema);
  }
  return temp_only ? "temp" : main_only ? cat.database->default_schema() : "";
}

// Drops the visible object named by a DDL target. Session-registered queries are
// temporary tables, so they are checked before stored temporary objects.
bool DropObject(detail::SessionCatalog& cat, const std::string& catalog, const std::string& schema,
                const std::string& name, CatalogObjectKind kind, Position pos,
                const std::function<bool()>& cancelled = {}) {
  return cat.DropVisible(VisibleSchema(cat, catalog, schema, pos), name, kind, cancelled);
}

static Query PlanExplainedAs(const detail::ActiveStatement& active, const Session& session, const StatementAst& stmt,
                             const std::map<std::string, Query>& tables, const std::vector<BoundParam>& params,
                             const TableResolver& resolver, std::optional<int64_t> time_us) {
  const auto cached = CachedResolver(resolver);
  StatementState statement(active, &stmt, time_us);
  PlannerState st{session, statement, tables, params};
  st.table_resolver = cached ? &cached : nullptr;
  return PlanQuery(st, *std::get<ExplainAst>(stmt.body).query).query;
}

Query PlanExplained(const Session& session, const StatementAst& stmt,
                    const std::map<std::string, Query>& tables,
                    const std::vector<BoundParam>& params,
                    const TableResolver& resolver) {
  if (!std::holds_alternative<ExplainAst>(stmt.body)) throw EngineError(ErrorCode::Invalid, "not an EXPLAIN statement");
  return detail::ActiveStatement::Plan(session, [&](const detail::ActiveStatement& statement) {
    std::optional<int64_t> time_us;
    const auto limited = WithLimits(statement, session, stmt, params, time_us);
    return PlanExplainedAs(statement, session, limited ? *limited : stmt, tables, params, resolver, time_us);
  });
}

Table ExplainAnalyzeResult(const Query& planned, const std::optional<QueryProfile>& profile, const ExecutionOptions& options) {
  return MakeUtf8Table({"plan"}, {{detail::QueryAccess::Explain(planned, options.memory_limit) + FormatProfileSummary(profile)}});
}

// The columns that CREATE TABLE lists.
static Schema ColumnsOf(const CreateTableAsAst& create) {
  Schema columns;
  std::unordered_set<std::string> seen;
  for (const auto& c : create.columns) {
    if (!seen.insert(detail::FoldAscii(c.name)).second) Fail(c.pos, "duplicate column name: " + c.name);
    columns.fields.push_back({c.name, ParseSqlType(c.type), !c.not_null, {}});
  }
  return columns;
}

// The rows of CREATE TABLE AS for the table that the host has made of its columns: with other types, in another order or
// with more columns. `query` has given `created`.
static PreparedInsert RowsForNewTable(PlannerState& st, const HostWrite& host, const Query& query, const Schema& created, Position pos) {
  const Schema& table = host.schema();
  std::vector<std::optional<size_t>> source_of(table.fields.size());
  std::vector<bool> taken(table.fields.size());
  for (size_t c = 0; c < created.fields.size(); ++c) {
    const auto& name = created.fields[c].name;
    if (std::ranges::none_of(table.fields, [&](const Field& f) { return detail::FoldAscii(f.name) == detail::FoldAscii(name); }))
      Fail(pos, "the catalog has created " + host.name() + " without the column " + name);
    source_of[StoredColumn(table, name, taken, "CREATE TABLE", pos)] = c;
  }
  Relation rows{query, {}};
  rows.query = RenameToFresh(st, query, "", rows.columns);
  PreparedInsert out{{}, {}, host.Filled(source_of), query};
  std::vector<SelectItemAst> items;
  for (const auto column : out.columns) {
    const auto& field = table.fields[column];
    out.schema.fields.push_back(field);
    items.push_back({CastTo(PhysicalColumn(rows.columns[*source_of[column]].physical, pos), field.type, pos),
                     "__qx_value" + std::to_string(column)});
  }
  out.query = PlanQuery(st, SelectFrom(PlannedTable(std::move(rows), pos), std::move(items), std::nullopt, pos)).query;
  return out;
}

// CREATE TABLE in a catalog of the host, or nothing if the name is not in one. Returns the number of rows. With a
// query, this is an INSERT into a table that is only staged, in the same transaction.
template <class Plan>
static std::optional<int64_t> CreateInHost(const CreateTableAsAst& create, const Plan& plan, const ExecutionOptions& options,
                                           const std::function<bool()>& cancelled, bool& error_stands) {
  if (create.catalog.empty()) return {};
  std::unique_ptr<HostWrite> write;  // rolls back if anything fails
  std::optional<PreparedInsert> rows;
  const bool in_host = plan([&](PlannerState& st) {
    if (!st.statement.catalog.FindHost(create.catalog)) return false;
    if (create.temporary) Fail(create.pos, "temporary objects cannot name a catalog of the application: " + create.catalog);
    CreateTableRequest request{ColumnsOf(create), create.or_replace};
    auto* const host = WriteOf(st, "CREATE TABLE", create.catalog, create.schema, create.name, create.pos);
    std::optional<Query> query;
    if (create.query) {
      query = PlanQuery(st, *create.query).query;
      request.schema = query->schema();
      for (auto& field : request.schema.fields) field.nullable = true;
    }
    if (!host->Create(request)) {
      if (create.if_not_exists) return true;
      Fail(create.pos, "table already exists: " + host->name());
    }
    if (query) {
      host->Resolve(WriteKind::Insert);
      rows = RowsForNewTable(st, *host, *query, request.schema, create.pos);
    }
    write = std::move(st.statement.write);
    return true;
  });
  if (!in_host) return {};
  if (!write && cancelled()) detail::ThrowCancelled();
  if (!write) return 0;
  if (rows) return write->Write(rows->query, rows->schema, rows->columns, options, cancelled, error_stands);
  write->Commit(cancelled, error_stands);
  return 0;
}

// `cancelled` also covers the statement itself, so a cancel between planning, running and publishing counts.
static SqlExecutionResult ExecuteAs(const detail::ActiveStatement& active, Session& session, const StatementAst& stmt,
                                    const std::map<std::string, Query>& tables, const ExecutionOptions& options,
                                    const std::vector<BoundParam>& params, const std::function<bool()>& cancelled,
                                    const TableResolver& resolver, std::optional<int64_t> statement_time_us,
                                    bool& error_stands) {
  auto check_cancelled = [&] {
    if (cancelled()) detail::ThrowCancelled();
  };
  StatementRunner run;
  // The options, with what is left of the memory limit.
  const auto rest = [&] {
    auto out = options;
    const auto limit = detail::RuntimeAccess::MemoryLimit(detail::RuntimeAccess::Bind(session), options.memory_limit);
    if (run.held) out.memory_limit = limit - std::min(run.held, limit - 1);
    out.profile = false;  // A statement that returns no rows has no place for one, and it would take memory beside the limit.
    return out;
  };
  auto collect = [&](const Query& q, ExecutionOptions opts, bool stored = false) -> Table {
    check_cancelled();
    opts.cancel = active.token();
    auto running = detail::QueryAccess::StartCollect(q, opts, stored);
    error_stands = true;
    if (cancelled()) {
      running.Cancel();
      (void)running.Finish();
      detail::ThrowCancelled();
    }
    Table table = running.Finish();
    if (stored) {
      SettleEntries(table);
      table = detail::WithoutIdleBits(detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(session)), table);
    }
    error_stands = false;
    run.held += running.HandedOver();
    return table;
  };
  run.collect = [&](const Query& q) { return collect(q, rest()); };
  run.build = [&](size_t count, StatementRunner::MakeBatch make) -> std::vector<Batch> {
    check_cancelled();
    const auto binding = detail::RuntimeAccess::Bind(session);
    detail::RuntimeAccess::CheckExternal(binding);  // or nothing here could wait for the job
    if (!count) return {};
    struct Job {
      StatementRunner::MakeBatch make;
      std::vector<std::optional<Batch>> batches;
      std::atomic<size_t> next{0}, made{0};
      uint64_t handed_over = 0;
    };
    const auto job = std::make_shared<Job>();
    job->make = std::move(make);
    job->batches.resize(count);
    const auto threads = detail::RuntimeAccess::CpuCapacity(binding);
    const auto running = detail::RuntimeAccess::Start(
        binding, [job](detail::QueryState& query, size_t) {
          const auto i = job->next.fetch_add(1);
          if (i >= job->batches.size()) return detail::InvokeResult::Finished;
          job->batches[i] = job->make(query.budget(), i);
          // All of them count in the memory limit until the last one is there, as in a query that collects.
          if (job->made.fetch_add(1) + 1 == job->batches.size())
            for (const auto& batch : job->batches) job->handed_over += query.TransferOutput(*batch);
          return detail::InvokeResult::Ready;
        }, detail::RuntimeAccess::MemoryLimit(binding, rest().memory_limit), {},
        std::max<size_t>(1, std::min({count, threads, options.max_contexts.value_or(threads)})),
        {}, false, {}, SIZE_MAX, nullptr, 0, false, options.tag, true, active.token());
    // `make` can use what is on the stack of the caller, so nothing may still run after an exception.
    struct Drain {
      detail::QueryState& query;
      ~Drain() {
        query.Cancel();
        try { query.Wait(); } catch (...) {}
      }
    };
    {
      const Drain drain{*running};
      error_stands = true;
      if (cancelled()) running->Cancel();
      running->Wait();
      error_stands = false;
    }
    run.held += job->handed_over;
    std::vector<Batch> made;
    for (auto& batch : job->batches) made.push_back(std::move(*batch));
    return made;
  };
  check_cancelled();
  if (std::holds_alternative<QueryAst>(stmt.body) ||
      std::holds_alternative<ShowTablesAst>(stmt.body) ||
      std::holds_alternative<DescribeAst>(stmt.body)) {
    Query q = PlanAs(active, session, stmt, tables, params, resolver, statement_time_us);
    return {collect(q, options), -1};
  }
  if (const auto* ex = std::get_if<ExplainAst>(&stmt.body)) {
    Query planned = PlanExplainedAs(active, session, stmt, tables, params, resolver, statement_time_us);
    if (!ex->analyze) {
      check_cancelled();
      return {MakeUtf8Table({"plan"}, {{detail::QueryAccess::Explain(planned, options.memory_limit)}}), -1};
    }
    ExecutionOptions prof_opts = options;
    prof_opts.profile = true;
    Table res = collect(planned, prof_opts);
    return {ExplainAnalyzeResult(planned, res.profile(), options), -1};
  }

  const auto cached = CachedResolver(resolver);
  const TableResolver* active_resolver = cached ? &cached : nullptr;

  // The snapshot and the answers of the host end with the planning. A long run keeps no dropped table alive.
  const auto plan = [&](const auto& make) {
    StatementState statement(active, &stmt, statement_time_us);
    PlannerState st{session, statement, tables, params};
    st.table_resolver = active_resolver;
    return make(st);
  };

  auto cat = detail::CatalogAccess::Get(session);
  cat->CheckOpen();

  if (const auto* cv = std::get_if<CreateViewAst>(&stmt.body)) {
    // A view stores its SQL text: a placeholder would read whatever its future reader binds.
    if (stmt.param_count > 0) Fail(cv->pos, "a view definition cannot use parameters");
    const auto target = ResolveDdlTarget(*cat, cv->catalog, cv->schema, cv->temporary, cv->pos);
    const auto& target_db = target.db;
    const std::string& schema = target.schema;
    if (cv->if_not_exists && target_db->Lookup(schema, cv->name)) {
      check_cancelled();
      return {std::nullopt, 0};
    }
    // Validate view query against catalog (without per-call tables shadowing persistent views).
    Schema view_schema = [&] {
      const std::map<std::string, Query> empty_tables;
      StatementState statement(active, &stmt, statement_time_us);
      PlannerState st{session, statement, empty_tables, params};
      st.in_persistent_view = true;
      st.allow_temp_in_view = target.temporary;
      return PlanQuery(st, *cv->query).query.schema();
    }();
    if (cv->columns.size() > view_schema.fields.size())
      Fail(cv->pos, "view '" + cv->name + "': " + TooManyNames(cv->columns.size(), view_schema.fields.size()));
    for (size_t i = 0; i < cv->columns.size(); ++i) view_schema.fields[i].name = cv->columns[i];
    (void)cat->PutObject(target.temporary, cv->name,
                         detail::ViewCatalogEntry{cv->query_sql, cv->columns, std::move(view_schema)},
                         PutMode(cv->or_replace, cv->if_not_exists), cancelled);
    return {std::nullopt, 0};
  }

  if (const auto* dv = std::get_if<DropViewAst>(&stmt.body)) {
    const bool dropped = DropObject(*cat, dv->catalog, dv->schema, dv->name, CatalogObjectKind::View, dv->pos, cancelled);
    if (!dropped && !dv->if_exists) Fail(dv->pos, "view does not exist: " + dv->name);
    return {std::nullopt, 0};
  }

  if (const auto* ct = std::get_if<CreateTableAsAst>(&stmt.body)) {
    if (const auto rows = CreateInHost(*ct, plan, options, cancelled, error_stands)) return {std::nullopt, *rows};
    const auto target = ResolveDdlTarget(*cat, ct->catalog, ct->schema, ct->temporary, ct->pos);
    const auto& target_db = target.db;
    const std::string& schema = target.schema;
    if (ct->if_not_exists && target_db->Lookup(schema, ct->name)) {
      check_cancelled();
      return {std::nullopt, 0};
    }
    std::optional<Table> table;
    if (ct->query) {
      const Query planned = plan([&](PlannerState& st) { return PlanQuery(st, *ct->query).query; });
      // The rows can come from columns that hold no null. The columns of the new table can, as after
      // CREATE TABLE with their types.
      table = collect(detail::QueryAccess::Nullable(planned), options, true);
    } else {
      table = Table::FromBatches(ColumnsOf(*ct), {});
    }
    Table materialized = std::move(*table);
    const int64_t nrows = static_cast<int64_t>(materialized.num_rows());
    // IF NOT EXISTS is decided again at publication: another session may have created
    // the name while this statement ran. Cancelled is also re-checked under the lock.
    const bool created = cat->PutObject(target.temporary, ct->name, detail::TableCatalogEntry{std::move(materialized)},
                                        PutMode(ct->or_replace, ct->if_not_exists), cancelled);
    return {std::nullopt, created ? nrows : 0};
  }


  if (const auto changing = AsChanging(stmt)) {
    std::unique_ptr<HostWrite> write;  // rolls back if anything fails
    if (!changing->catalog.empty()) {
      struct Changes { Query query; Schema schema; std::vector<size_t> columns; };
      auto changes = plan([&](PlannerState& st) -> std::optional<Changes> {
        auto of_host = HostChanges::Of(st, stmt);
        if (!of_host) return {};
        Changes out{of_host->Plan(st, stmt), std::move(of_host->schema), std::move(of_host->columns)};
        write = std::move(st.statement.write);
        return out;
      });
      if (changes) return {std::nullopt, write->Write(changes->query, changes->schema, std::move(changes->columns), options, cancelled, error_stands)};
    }
    auto statement = std::make_optional<StatementState>(active, &stmt, statement_time_us);
    const PreparedChanges prepared = PrepareChanges(*cat, statement->catalog, stmt);
    if (const auto* del = std::get_if<DeleteAst>(&stmt.body); del && !del->where) {
      const uint64_t rows = prepared.stored.scan ? prepared.stored.scan->rows : prepared.stored.table.num_rows();
      PublishRewrite(*cat, prepared.stored, del->name, Table::FromBatches(prepared.stored.table.schema(), {}), cancelled, del->pos);
      return {std::nullopt, static_cast<int64_t>(rows)};
    }
    const Table read = prepared.stored.scan
                           ? run.collect(detail::QueryAccess::Make(session, std::make_shared<detail::Input>(prepared.stored.scan->plan)))
                           : prepared.stored.table;
    auto planned = [&] {
      PlannerState st{session, *statement, tables, params};
      st.table_resolver = active_resolver;
      st.rewrite_source = session.FromTable(prepared.places ? WithPlaces(read, run) : read);
      return PlanChanges(st, stmt, prepared);
    }();
    statement.reset();
    if (!planned) return {std::nullopt, 0};
    std::optional<Table> rows;
    int64_t affected = 0;
    try {
      // UPDATE and DELETE read the whole table, so they can tidy it up as well. A MERGE of a few rows should not pay for
      // that.
      const TableChanges changes{run.collect(*planned), prepared.columns, prepared.updated, !std::holds_alternative<MergeAst>(stmt.body)};
      planned.reset();  // It has the places of all rows, but the changes can share them, so they still count.
      affected = static_cast<int64_t>(changes.rows.num_rows());
      rows = ApplyChanges(read, changes, run);
    } catch (const EngineError& e) {
      if (e.code() == ErrorCode::Cancelled || typeid(e) != typeid(EngineError)) throw;  // One of the host stays as it is.
      throw EngineError(e.code(), std::string(changing->verb) + " " + changing->name + ": " + e.what());
    }
    PublishRewrite(*cat, prepared.stored, changing->name, std::move(*rows), cancelled, changing->pos);
    return {std::nullopt, affected};
  }

  if (const auto* ins = std::get_if<InsertAst>(&stmt.body)) {
    std::unique_ptr<HostWrite> write;  // rolls back if anything fails
    const auto prepared = plan([&](PlannerState& st) {
      auto result = PrepareInsert(*cat, st, *ins);
      write = std::move(st.statement.write);
      return result;
    });
    if (write)
      return {std::nullopt, write->Write(prepared.query, prepared.schema, prepared.columns, options, cancelled, error_stands)};
    std::optional<Table> rows;
    try {
      rows = detail::WithSchema(collect(prepared.query, rest(), true), prepared.schema);
    } catch (const EngineError& e) {
      if (e.code() == ErrorCode::Cancelled || typeid(e) != typeid(EngineError)) throw;  // One of the host stays as it is.
      throw EngineError(e.code(), std::string("INSERT into ") + ins->name + ": " + e.what());
    }
    const auto inserted = static_cast<int64_t>(rows->num_rows());
    auto materialize_scan = [&](const detail::RegisteredScan& scan) {
      try {
        return run.collect(detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan.plan)));
      } catch (const EngineError& e) {
        if (e.code() == ErrorCode::Cancelled || typeid(e) != typeid(EngineError)) throw;
        throw EngineError(e.code(), std::string("INSERT into ") + ins->name + ": " + e.what());
      }
    };
    using Status = detail::DatabaseCatalog::IngestStatus;
    switch (cat->Ingest(*prepared.target.db, prepared.target.schema, ins->name, std::move(*rows),
                        detail::DatabaseCatalog::IngestMode::Append, cancelled, materialize_scan)) {
      case Status::Ok: break;
      case Status::Cancelled: detail::ThrowCancelled();
      case Status::NotFound: Fail(ins->pos, "table does not exist: " + ins->name);
      case Status::AlreadyExists:
      case Status::SchemaMismatch: Fail(ins->pos, "table " + ins->name + " changed while rows were inserted");
    }
    return {std::nullopt, inserted};
  }

  if (const auto* dt = std::get_if<DropTableAst>(&stmt.body)) {
    std::unique_ptr<HostWrite> write;
    const bool in_host = !dt->catalog.empty() && plan([&](PlannerState& st) {
      auto* const host = WriteOf(st, "DROP TABLE", dt->catalog, dt->schema, dt->name, dt->pos);
      if (host && host->Drop()) write = std::move(st.statement.write);
      return host != nullptr;
    });
    if (write) write->Commit(cancelled, error_stands);
    else if (in_host && cancelled()) detail::ThrowCancelled();
    else if (in_host && !dt->if_exists) Fail(dt->pos, "table does not exist: " + dt->catalog + "." + dt->schema + "." + dt->name);
    if (in_host) return {std::nullopt, 0};
    const bool dropped = DropObject(*cat, dt->catalog, dt->schema, dt->name, CatalogObjectKind::Table, dt->pos, cancelled);
    if (!dropped && !dt->if_exists) Fail(dt->pos, "table does not exist: " + dt->name);
    return {std::nullopt, 0};
  }

  if (const auto* at = std::get_if<AlterTableAst>(&stmt.body)) {
    if (!cat->DeclarePrimaryKey(VisibleSchema(*cat, at->catalog, at->schema, at->pos), at->name, at->primary_key,
                                cancelled))
      Fail(at->pos, "table does not exist: " + at->name);
    return {std::nullopt, 0};
  }

  if (const auto* cp = std::get_if<CopyAst>(&stmt.body)) {
    auto hooks = cat->GetFormatHooks(cp->format);
    if (!hooks.write) {
      const auto label = detail::FileFormatLabel(cp->format);
      Fail(cp->pos, label + " SQL support is not enabled; call Enable" + label + "Sql(session)", ErrorCode::NotImplemented);
    }
    const Query planned = plan([&](PlannerState& st) { return PlanQuery(st, *cp->query).query; });
    check_cancelled();
    detail::CopyWriteOptions write_options{cp->compression, cp->compression_level, cp->overwrite, {},
                                           cp->bloom_filter_false_positive_ratio, cp->bloom_filter_max_bytes};
    if (!cp->bloom_filter_columns.empty()) {
      const auto& schema = planned.schema();
      std::vector<bool> taken(schema.fields.size(), false);
      write_options.bloom_filter_columns.reserve(cp->bloom_filter_columns.size());
      for (const auto& col : cp->bloom_filter_columns)
        write_options.bloom_filter_columns.push_back(schema.fields[StoredColumn(schema, col, taken, "COPY", cp->pos)].name);
    }
    ExecutionOptions copy_opts = options;
    copy_opts.profile = false;
    copy_opts.cancel = active.token();
    auto running = hooks.write(planned, cp->path, write_options, copy_opts, cancelled);
    error_stands = true;
    if (cancelled()) running.Cancel();
    (void)running.Finish();
    return {std::nullopt, -1};
  }

  throw EngineError(ErrorCode::Internal, "unhandled SQL statement kind");
}

static SqlExecutionResult ExecuteOne(const detail::ActiveStatement* script, Session& session, const StatementAst& stmt,
                                     const std::map<std::string, Query>& tables, const ExecutionOptions& options,
                                     const std::vector<BoundParam>& params, const std::function<bool()>& cancelled,
                                     const TableResolver& resolver, std::optional<int64_t> statement_time_us) {
  detail::ActiveStatement statement(session, script, script ? CancelToken{} : options.cancel);
  const auto stopped = [&] { return (cancelled && cancelled()) || statement.cancelled(); };
  const bool reads = std::holds_alternative<QueryAst>(stmt.body) || std::holds_alternative<ExplainAst>(stmt.body) ||
                     std::holds_alternative<ShowTablesAst>(stmt.body) || std::holds_alternative<DescribeAst>(stmt.body);
  bool error_stands = false;
  return detail::WithCleanup([&] {
    const auto limited = WithLimits(statement, session, stmt, params, statement_time_us);
    auto result = ExecuteAs(statement, session, limited ? *limited : stmt, tables, options, params, stopped, resolver,
                            statement_time_us, error_stands);
    // One that writes has decided when it published.
    if (reads) statement.Finish();
    return result;
  }, [&] {
    // A query says itself whether it was cancelled before it failed, and so does the commit of a host. Any other
    // error can have come from the cancel, for example because Close() has dropped a catalog.
    if (!error_stands) statement.Finish();
  });
}

SqlExecutionResult ExecuteStatement(Session& session, const StatementAst& stmt,
                                    const std::map<std::string, Query>& tables,
                                    const ExecutionOptions& options,
                                    const std::vector<BoundParam>& params,
                                    const std::function<bool()>& cancelled,
                                    const TableResolver& resolver,
                                    std::optional<int64_t> statement_time_us) {
  return ExecuteOne(nullptr, session, stmt, tables, options, params, cancelled, resolver, statement_time_us);
}

SqlExecutionResult ExecuteScript(Session& session, std::string_view text, const std::map<std::string, Query>& tables,
                                 const ExecutionOptions& options, const TableResolver& resolver, const ParamValues& params) {
  // Each statement is one of its own. This one stands for all from the start, so that a cancel before the first
  // one or between two of them counts.
  const detail::ActiveStatement script(session, nullptr, options.cancel);
  const auto statements = ParseScript(text, HostAggregatesOf(session));
  if (statements.empty()) throw EngineError(ErrorCode::Invalid, "empty SQL script");
  if (!params.empty()) {
    if (statements.size() > 1)
      throw EngineError(ErrorCode::Invalid, "a script of " + std::to_string(statements.size()) +
                                                " statements cannot have parameters; run them one by one");
    const auto cached = CachedResolver(resolver);
    const auto bound = BindValues(script, session, statements[0], tables, cached, params);
    return ExecuteOne(&script, session, statements[0], tables, options, bound, {}, cached, std::nullopt);
  }
  SqlExecutionResult last;
  for (const auto& statement : statements)
    last = ExecuteOne(&script, session, statement, tables, options, {}, {}, resolver, std::nullopt);
  return last;
}

std::vector<std::optional<Type>> InferParameterTypes(
    const Session& session, const StatementAst& stmt,
    const std::map<std::string, Query>& tables,
    const std::vector<std::optional<BoundParam>>* known_params) {
  if (stmt.param_count == 0) return {};
  return PlanForTypes(session, stmt, tables, {}, known_params);
}

bool IsStandaloneExpr(const ExprAst& ast, bool no_columns, int64_t own_elements) {
  if (no_columns && IsCurrentDateOrTimestamp(ast)) return true;
  if (ast.kind == ExprKind::Element) return ast.param_index / 2 >= own_elements;
  if (ast.kind == ExprKind::Column || ast.kind == ExprKind::Star ||
      ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists ||
      ast.kind == ExprKind::InSubquery || ast.kind == ExprKind::QuantifiedSubquery) {
    return false;
  }
  if (ast.kind == ExprKind::Call && (ast.window || ContainsAggregate(ast) || ContainsUnnest(ast))) return false;
  // The functions over lists inside of this one have higher numbers.
  if (ast.kind == ExprKind::Call && ast.text == "__list_apply") own_elements = std::min(own_elements, ast.param_index);
  for (const auto& a : ast.args) {
    if (!IsStandaloneExpr(a, no_columns, own_elements)) return false;
  }
  if (ast.filter && !IsStandaloneExpr(*ast.filter, no_columns, own_elements)) return false;
  return true;
}

namespace {

bool ContainsParam(const ExprAst& ast) {
  if (ast.kind == ExprKind::Param) return true;
  for (const auto& a : ast.args) {
    if (ContainsParam(a)) return true;
  }
  if (ast.filter && ContainsParam(*ast.filter)) return true;
  return false;
}

void RecordParquetParamExpr(PlannerState& st, const ExprAst& expr) {
  if (!st.inferred_params) return;
  if (expr.kind == ExprKind::Param) {
    const size_t idx = static_cast<size_t>(expr.param_index - 1);
    RecordParamTypeIndices(st, {idx}, Type::Utf8);
    return;
  }
  if (expr.kind == ExprKind::Call && expr.text == "__list_literal") {
    for (const auto& elem : expr.args) RecordParquetParamExpr(st, elem);
  }
}

void CollectUnboundQueryConstraints(PlannerState& st, const QueryAst& q);

void CollectUnboundExprConstraints(PlannerState& st, const ExprAst& ast,
                                   std::optional<Type> expected = std::nullopt);

void CollectUnboundFrameConstraints(PlannerState& st, const FrameAst& frame) {
  const bool counts = frame.unit != WindowFrame::Unit::Range;
  for (const auto* bound : {&frame.start, &frame.end}) {
    if (bound->offset)
      CollectUnboundExprConstraints(st, *bound->offset, counts ? std::optional(Type(Type::Int64)) : std::nullopt);
  }
}

void CollectUnboundExprConstraints(PlannerState& st, const ExprAst& ast, std::optional<Type> expected) {
  if (ast.subquery) {
    CollectUnboundQueryConstraints(st, *ast.subquery);
    for (const auto& a : ast.args) CollectUnboundExprConstraints(st, a);
    return;
  }
  if (ContainsParam(ast) && IsStandaloneExpr(ast)) {
    try {
      (void)BindExpr(st, ast, {}, nullptr, nullptr, expected);
    } catch (const EngineError&) {
    }
    return;
  }
  for (const auto& a : ast.args) CollectUnboundExprConstraints(st, a);
  if (ast.filter) CollectUnboundExprConstraints(st, *ast.filter, Type::Boolean);
  if (ast.window) {
    for (const auto& p : ast.window->partition_by) CollectUnboundExprConstraints(st, p);
    for (const auto& o : ast.window->order_by) CollectUnboundExprConstraints(st, o.expr);
    if (ast.window->frame) CollectUnboundFrameConstraints(st, *ast.window->frame);
  }
}

void CollectUnboundTableConstraints(PlannerState& st, const TableRefAst& ref) {
  switch (ref.kind) {
    case TableRefKind::TableFunc: {
      CheckTableFunctionSchema(st, ref);
      const auto fn = detail::FoldAscii(ref.name);
      if (const auto host = FindTableFunction(st, fn)) {
        (void)ArgumentsOfCall(st, host->name, host->function, ref);
        break;
      }
      RefuseArgumentNames(st, ref);
      if (fn == "quixote_functions") {
        if (!ref.func_args.empty()) Fail(ref.pos, "table function 'quixote_functions' takes no arguments");
        break;
      }
      if (fn.starts_with("read_") && KnownFileFormat(fn.substr(5))) {
        for (const auto& arg : PathArguments(ref)) RecordParquetParamExpr(st, arg);
      } else if (IsUnnest(ref)) {
        for (const auto& arg : ref.func_args) CollectUnboundExprConstraints(st, arg);
      } else {
        (void)PlanSeries(st, ref);  // Needs no other table, and gives its parameters their types.
      }
      break;
    }
    case TableRefKind::Subquery:
    case TableRefKind::Summary:
      if (ref.left) CollectUnboundTableConstraints(st, *ref.left);
      if (ref.subquery) CollectUnboundQueryConstraints(st, *ref.subquery);
      break;
    case TableRefKind::Join:
      if (ref.left) CollectUnboundTableConstraints(st, *ref.left);
      if (ref.right) CollectUnboundTableConstraints(st, *ref.right);
      if (ref.on) CollectUnboundExprConstraints(st, *ref.on, Type::Boolean);
      break;
    case TableRefKind::Table:
      break;
  }
}

void CollectUnboundQueryConstraints(PlannerState& st, const QueryAst& q) {
  for (const auto& cte : q.ctes) {
    if (cte.query) CollectUnboundQueryConstraints(st, *cte.query);
  }
  if (const auto* sel = std::get_if<SelectAst>(&q.body)) {
    if (sel->from) CollectUnboundTableConstraints(st, *sel->from);
    for (const auto& d : sel->distinct_on) CollectUnboundExprConstraints(st, d);
    for (const auto& it : sel->items) CollectUnboundExprConstraints(st, it.expr);
    if (sel->where) CollectUnboundExprConstraints(st, *sel->where, Type::Boolean);
    for (const auto& g : sel->group_by) CollectUnboundExprConstraints(st, g);
    for (const auto& gs : sel->grouping_sets) {
      for (const auto& g : gs) CollectUnboundExprConstraints(st, g);
    }
    if (sel->having) CollectUnboundExprConstraints(st, *sel->having, Type::Boolean);
    for (const auto& nw : sel->windows) {
      for (const auto& p : nw.spec.partition_by) CollectUnboundExprConstraints(st, p);
      for (const auto& o : nw.spec.order_by) CollectUnboundExprConstraints(st, o.expr);
      if (nw.spec.frame) CollectUnboundFrameConstraints(st, *nw.spec.frame);
    }
    if (sel->qualify) CollectUnboundExprConstraints(st, *sel->qualify, Type::Boolean);
  } else if (const auto* setop = std::get_if<SetOpAst>(&q.body)) {
    if (setop->left) CollectUnboundQueryConstraints(st, *setop->left);
    if (setop->right) CollectUnboundQueryConstraints(st, *setop->right);
  } else if (const auto* vals = std::get_if<ValuesAst>(&q.body)) {
    for (const auto& row : vals->rows) {
      for (const auto& cell : row) CollectUnboundExprConstraints(st, cell);
    }
  }
  for (const auto& o : q.order_by) CollectUnboundExprConstraints(st, o.expr);
}

void CollectUnboundStatementConstraints(PlannerState& st, const StatementAst& stmt) {
  if (const auto* q = std::get_if<QueryAst>(&stmt.body)) {
    CollectUnboundQueryConstraints(st, *q);
  } else if (const auto* ex = std::get_if<ExplainAst>(&stmt.body)) {
    if (ex->query) CollectUnboundQueryConstraints(st, *ex->query);
  } else if (const auto* ct = std::get_if<CreateTableAsAst>(&stmt.body)) {
    if (ct->query) CollectUnboundQueryConstraints(st, *ct->query);
  } else if (const auto* ins = std::get_if<InsertAst>(&stmt.body)) {
    if (ins->query) CollectUnboundQueryConstraints(st, *ins->query);
  } else if (AsChanging(stmt)) {
    if (const auto* merge = std::get_if<MergeAst>(&stmt.body)) CollectUnboundTableConstraints(st, *merge->source);
    const auto of_host = HostChanges::Of(st, stmt);
    const auto schema = of_host ? of_host->write.schema()
                                : PrepareChanges(*detail::CatalogAccess::Get(st.session), st.statement.catalog, stmt).stored.table.schema();
    ForEachValue(stmt, schema, [&](const ExprAst& value, std::optional<Type> type) {
      CollectUnboundExprConstraints(st, value, std::move(type));
    });
  } else if (const auto* cp = std::get_if<CopyAst>(&stmt.body)) {
    if (cp->query) CollectUnboundQueryConstraints(st, *cp->query);
  } else if (const auto* desc = std::get_if<DescribeAst>(&stmt.body)) {
    if (desc->query) CollectUnboundQueryConstraints(st, *desc->query);
  }
}

// Whether a type has the lists, structs and maps of `shape`, where Int32 stands for what nobody knows.
bool HasShape(const Type& type, const Type& shape) {
  detail::CheckStack();
  if (shape.is_list() && type.is_list()) return HasShape(type.value_field().type, shape.value_field().type);
  if (shape.id() == TypeId::kMap && type.id() == TypeId::kMap)
    return HasShape(type.key_field().type, shape.key_field().type) && HasShape(type.item_field().type, shape.item_field().type);
  if (shape.id() == TypeId::kStruct && type.id() == TypeId::kStruct)
    return std::ranges::all_of(shape.fields(), [&](const Field& part) {
      return std::ranges::any_of(type.fields(), [&](const Field& field) { return detail::FoldAscii(field.name) == detail::FoldAscii(part.name) && HasShape(field.type, part.type); });
    });
  return shape == Type::Int32 || type == shape;
}

struct InferencePassResult {
  std::vector<std::vector<Type>> candidates;
  std::vector<std::optional<Type>> insert_types;
  std::vector<std::optional<Type>> defaults;
  bool types_depend = false;
  bool open_elements = false;
  bool unbound = false;  // A table needs a value, such as the path of a file, so the statement cannot be planned as a whole.
};

InferencePassResult RunInferencePass(StatementState& statement, const Session& session, const StatementAst& stmt,
                                     const std::map<std::string, Query>& tables,
                                     const std::vector<BoundParam>& params,
                                     Type placeholder_type,
                                     const std::vector<std::optional<BoundParam>>* known_params = nullptr,
                                     const TableResolver* resolver = nullptr,
                                     bool* stopped = nullptr,  // If given, an error in the statement ends the pass and not the call.
                                     bool settle_elements = false) {
  InferencePassResult out;
  out.candidates.resize(stmt.param_count);
  PlannerState st{session, statement, tables, params};
  st.ends_at_unknown = true;
  st.inferring_types = true;
  st.table_resolver = resolver;
  st.settle_elements = settle_elements;
  if (params.empty()) {
    st.inferred_params = &out.candidates;
    st.placeholder_type = placeholder_type;
    st.known_params = known_params;
  }
  bool unbound = false;
  const auto stop = [&](const EngineError& error) {  // In a handler.
    if (!stopped || error.code() == ErrorCode::Cancelled) throw;
    *stopped = true;
  };
  try {
    if (const auto* q = std::get_if<QueryAst>(&stmt.body)) {
      (void)PlanQuery(st, *q);
    } else if (const auto* ex = std::get_if<ExplainAst>(&stmt.body)) {
      (void)PlanQuery(st, *ex->query);
    } else if (const auto* ct = std::get_if<CreateTableAsAst>(&stmt.body)) {
      if (ct->query) (void)PlanQuery(st, *ct->query);
    } else if (const auto* ins = std::get_if<InsertAst>(&stmt.body)) {
      (void)PrepareInsert(*detail::CatalogAccess::Get(session), st, *ins);
    } else if (const auto of_host = HostChanges::Of(st, stmt)) {
      (void)of_host->Plan(st, stmt);
    } else if (AsChanging(stmt)) {
      const auto prepared = PrepareChanges(*detail::CatalogAccess::Get(session), statement.catalog, stmt);
      const auto& schema = prepared.stored.table.schema();
      st.rewrite_source = session.FromTable(Table::FromBatches(prepared.places ? SchemaWithPlaces(schema) : schema, {}));
      (void)PlanChanges(st, stmt, prepared);
    } else if (const auto* cp = std::get_if<CopyAst>(&stmt.body)) {
      (void)PlanQuery(st, *cp->query);
    } else if (const auto* desc = std::get_if<DescribeAst>(&stmt.body)) {
      if (desc->query) (void)PlanQuery(st, *desc->query);
    }
  } catch (const UnboundTableParam&) {
    unbound = true;
  } catch (const EngineError& error) {
    stop(error);
  }
  // Not in the handler: this walks the whole statement again, and on Windows the stack is free only after it.
  try {
    if (unbound) CollectUnboundStatementConstraints(st, stmt);
    if (params.empty() && !(stopped && *stopped))
      for (const auto& limit : stmt.open_limits) if (limit.value->kind != ExprKind::Param) (void)BindLimit(st, limit);
  } catch (const EngineError& error) {
    stop(error);
  }
  out.insert_types = std::move(st.inferred_insert_types);
  out.defaults = std::move(st.inferred_param_defaults);
  out.types_depend = st.types_depend;
  out.open_elements = st.open_elements;
  out.unbound = unbound;
  return out;
}

struct FoundTypes {
  std::vector<std::optional<Type>> types;
  std::vector<bool> certain;  // A place takes only this type. The others are guesses.
  std::vector<std::vector<Type>> others;  // What other places take. It does not have the shape of the type that was found.
  bool depend = false;  // Whether the type of one can follow from that of another.
  bool open_elements = false;
  bool unbound = false;
};

FoundTypes FindTypes(StatementState& statement, const Session& session, const StatementAst& stmt, const std::map<std::string, Query>& tables,
                     const std::vector<std::optional<BoundParam>>* known_params, const TableResolver* resolver, bool* stopped,
                     bool settle_elements = false) {
  const std::vector<BoundParam> params;
  auto pass1 = RunInferencePass(statement, session, stmt, tables, params, Type::Int32, known_params, resolver, stopped, settle_elements);

  // If any parameter received Int32 (pass 1's placeholder type) as its leading candidate,
  // re-plan with a different placeholder type. Candidates that vary with the placeholder
  // are placeholder artifacts rather than real constraints from the query.
  bool needs_probe = false;
  for (const auto& cands : pass1.candidates) {
    if (!cands.empty() && cands.front() == Type::Int32) {
      needs_probe = true;
      break;
    }
  }

  std::optional<InferencePassResult> pass2;
  if (needs_probe) {
    for (Type probe : {Type::Utf8, Type::Date32, Type::Int64}) {
      try {
        pass2 = RunInferencePass(statement, session, stmt, tables, params, probe, known_params, resolver, nullptr, settle_elements);
        break;
      } catch (const EngineError&) {
      }
      statement.Check();
    }
  }

  FoundTypes found{std::vector<std::optional<Type>>(stmt.param_count), std::vector<bool>(stmt.param_count), std::vector<std::vector<Type>>(stmt.param_count)};
  auto& inferred = found.types;
  found.open_elements = pass1.open_elements;
  found.unbound = pass1.unbound;
  found.depend = pass1.types_depend || std::ranges::any_of(pass1.defaults, [](const auto& type) { return type && type->is_nested(); });
  for (size_t i = 0; i < stmt.param_count; ++i) {
    // A default that is a list, a struct or a map comes from a place that takes nothing else, and only what is in it is open. len($1) and
    // $1::VARCHAR would take a text, and $1::VARCHAR[] a list, but it also has a place beside {'a': NULL}.
    const Type* shape = i < pass1.defaults.size() && pass1.defaults[i] && pass1.defaults[i]->is_nested() ? &*pass1.defaults[i] : nullptr;
    const auto fits = [&](const Type& type) { return !shape || HasShape(type, *shape); };
    // Tier 1: real type constraints (invariant under changing the placeholder type).
    for (const Type& t : pass1.candidates[i]) {
      if (pass2 && std::ranges::find(pass2->candidates[i], t) == pass2->candidates[i].end()) continue;
      if (!fits(t)) {
        found.others[i].push_back(t);
        continue;
      }
      inferred[i] = t;
      break;
    }
    // Tier 2: INSERT destination column type.
    if (!inferred[i] && i < pass1.insert_types.size() && pass1.insert_types[i]) {
      if (fits(*pass1.insert_types[i])) inferred[i] = pass1.insert_types[i];
      else found.others[i].push_back(*pass1.insert_types[i]);
    }
    found.certain[i] = inferred[i].has_value();
    // Tier 3: generic fallback default (e.g. IS NULL, bare SELECT item).
    if (!inferred[i] && i < pass1.defaults.size() && pass1.defaults[i]) {
      inferred[i] = pass1.defaults[i];
    }
  }
  for (const auto& limit : stmt.open_limits) {
    if (limit.value->kind != ExprKind::Param) continue;
    if (const size_t i = static_cast<size_t>(limit.value->param_index) - 1; !inferred[i]) {
      inferred[i] = Type::Int64;
      found.certain[i] = true;
    }
  }
  return found;
}

std::vector<std::optional<Type>> PlanForTypesAs(
    StatementState& statement, const Session& session, const StatementAst& stmt,
    const std::map<std::string, Query>& tables,
    const std::vector<BoundParam>& params,
    const std::vector<std::optional<BoundParam>>* known_params, const TableResolver* resolver, bool* stopped) {
  // With bound values, validate with them; otherwise infer parameter types from their uses.
  if (!params.empty()) {
    const auto limited = WithLimits(statement, session, stmt, params);
    (void)RunInferencePass(statement, session, limited ? *limited : stmt, tables, params, Type::Int32, known_params, resolver);
    return std::vector<std::optional<Type>>(stmt.param_count);
  }

  const auto found = FindTypes(statement, session, stmt, tables, known_params, resolver, stopped);
  if (stmt.param_count == 0 || (stopped && *stopped)) return found.types;
  const auto typed_null = [](const std::optional<Type>& type) {
    BoundParam param;
    param.type = type.value_or(Type::Int32);
    param.is_null = param.unknown = true;
    return param;
  };

  // A parameter can have to fit another one, as in coalesce($1, $2), and only the other is beside something with a type. So those
  // that are certain are given, and the rest take their types from them. If none is certain, one guess decides: hex($1) asks for a text.
  auto given = known_params ? *known_params : std::vector<std::optional<BoundParam>>{};
  given.resize(stmt.param_count);
  auto last = found;
  bool failed = false;
  for (int round = 0; found.depend && round < 4; ++round) {  // $1 can depend on $2, and that on $3.
    bool more = false;
    size_t open = 0;
    for (size_t i = 0; i < given.size(); ++i) {
      if (given[i]) continue;
      if (last.certain[i]) {
        given[i] = typed_null(last.types[i]);
        more = true;
      } else {
        ++open;
      }
    }
    for (const bool nested : {false, true}) {
      if (more || open < 2) break;
      for (size_t i = 0; i < given.size(); ++i) {
        if (given[i] || !last.types[i] || last.types[i]->is_nested() != nested || *last.types[i] == Type::Int32) continue;
        given[i] = typed_null(last.types[i]);
        more = true;
        if (nested) break;  // A list or a struct can have open parts, which this one can fill.
      }
    }
    if (!more || !open) break;
    try {
      auto next = FindTypes(statement, session, stmt, tables, &given, resolver, nullptr);
      for (size_t i = 0; i < given.size(); ++i) if (given[i]) next.types[i] = last.types[i];
      last = std::move(next);
    } catch (const EngineError&) {
      statement.Check();
      failed = true;
      break;
    }
  }

  // What is open can also be a part of a type, and that part says too little about what its place takes: beside {'a': 1, 'b': NULL},
  // coalesce($1) also takes a DOUBLE for a, or a struct without b. So where types disagree, the statement is planned with them.
  if (found.unbound)  // Then nothing can check a guess for a lookup in a list either.
    return found.open_elements ? FindTypes(statement, session, stmt, tables, known_params, resolver, stopped, true).types : last.types;
  const bool changed = last.types != found.types;
  if (!changed && !failed && !found.open_elements && std::ranges::all_of(last.others, [](const auto& types) { return types.empty(); })) return found.types;
  const auto plans = [&](const std::vector<std::optional<Type>>& types) {
    std::vector<BoundParam> with;
    for (size_t i = 0; i < types.size(); ++i)
      with.push_back(known_params && i < known_params->size() && (*known_params)[i] ? *(*known_params)[i] : typed_null(types[i]));
    try {
      (void)PlanForTypesAs(statement, session, stmt, tables, with, known_params, resolver);
      return true;
    } catch (const EngineError&) {
      statement.Check();
      return false;
    }
  };
  if (plans(last.types)) return last.types;
  if (changed && plans(found.types)) return found.types;
  // Each parameter with one of its types, in all combinations up to a limit, because each one plans the whole statement.
  for (size_t number = 1; number <= 8; ++number) {
    auto types = last.types;
    size_t rest = number;
    for (size_t i = 0; i < types.size(); ++i) {
      const auto& others = last.others[i];
      if (const auto which = rest % (others.size() + 1)) types[i] = others[which - 1];
      rest /= others.size() + 1;
    }
    if (rest) break;
    if (plans(types)) return types;
  }
  // $1 = ANY($2), hex($1), -$1: the guess for hex is a text, which the minus does not take. Integers in the list fit all three.
  if (found.open_elements) {
    try {
      const auto types = FindTypes(statement, session, stmt, tables, known_params, resolver, nullptr, true).types;
      if (plans(types)) return types;
    } catch (const EngineError&) {
      statement.Check();
    }
  }
  return found.types;
}
}  // namespace

std::vector<std::optional<Type>> PlanForTypes(
    const Session& session, const StatementAst& stmt,
    const std::map<std::string, Query>& tables,
    const std::vector<BoundParam>& params,
    const std::vector<std::optional<BoundParam>>* known_params) {
  return detail::ActiveStatement::Plan(session, [&](const detail::ActiveStatement& active) {
    StatementState statement(active, &stmt);
    return PlanForTypesAs(statement, session, stmt, tables, params, known_params);
  });
}

void ValidateStatement(const Session& session, const StatementAst& stmt, const std::vector<BoundParam>& params) {
  detail::ActiveStatement::Plan(session, [&](const detail::ActiveStatement& active) {
    StatementState statement(active, &stmt);
    // Without parameters, the limits are known. One can be wrong, and a query in brackets that has one is a query of its own.
    const auto limited = stmt.param_count == 0 ? WithLimits(statement, session, stmt, params) : std::nullopt;
    auto types = PlanForTypesAs(statement, session, limited ? *limited : stmt, {}, params, nullptr);
    if (!params.empty() || stmt.param_count == 0) return types;
    std::vector<BoundParam> typed_nulls(stmt.param_count);
    for (size_t i = 0; i < types.size(); ++i) {
      typed_nulls[i].type = types[i].value_or(Type::Int32);
      typed_nulls[i].is_null = typed_nulls[i].unknown = true;
    }
    return PlanForTypesAs(statement, session, stmt, {}, typed_nulls, nullptr);
  });
}

static Schema SchemaOfObject(const Session& session, const detail::ActiveStatement& active, const detail::CatalogSnapshot& snapshot,
                             const detail::StoredCatalogObject& obj, bool is_temp,
                             StatementFileCache* shared_files, bool metadata_only) {
  if (!std::holds_alternative<detail::ViewCatalogEntry>(obj.payload)) return obj.table_schema();
  const std::map<std::string, Query> empty_tables;
  const std::vector<BoundParam> empty_params;
  // ExpandStoredObject adds the text of the view
  StatementState statement(active, nullptr, snapshot, shared_files, metadata_only);
  PlannerState st{session, statement, empty_tables, empty_params};
  Relation rel = ExpandStoredObject(st, obj, is_temp, obj.name, nullptr, Position{});
  const auto& fields = rel.query.schema().fields;
  Schema out;
  out.fields.reserve(rel.columns.size());
  for (const auto& c : rel.columns) {
    if (c.hidden) continue;
    bool nullable = c.nullable;
    for (const auto& f : fields) {
      if (f.name == c.physical) { nullable = f.nullable; break; }
    }
    out.fields.push_back({c.name, c.type, nullable, {}});
  }
  return out;
}

Schema ResolveCatalogObjectSchema(const Session& session, const detail::ActiveStatement& active, detail::CatalogSnapshot snapshot,
                                  const detail::StoredCatalogObject& obj, bool is_temp) {
  return SchemaOfObject(session, active, snapshot, obj, is_temp);
}

Schema ResolveListedSchema(const Session& session, detail::CatalogSnapshot snapshot,
                           const detail::StoredCatalogObject& obj, bool is_temp) {
  snapshot.hosts = nullptr;
  snapshot.only_listed = true;
  snapshot.table_functions = nullptr;
  return SchemaOfObject(session, detail::ActiveStatement(session), snapshot, obj, is_temp);
}

}  // namespace quixote::sql

namespace quixote {

Query Session::Sql(std::string_view sql_text, const SqlCatalog& tables) const {
  return sql::PlanText(*this, sql_text, tables);
}

Query Session::Sql(std::string_view sql_text, const std::vector<Value>& params, const SqlCatalog& tables) const {
  return sql::PlanText(*this, sql_text, tables, {}, {params.begin(), params.end()});
}

SqlExecutionResult Session::Execute(std::string_view sql_text, const SqlCatalog& tables) {
  return Execute(sql_text, tables, ExecutionOptions{});
}

SqlExecutionResult Session::Execute(std::string_view sql_text, const SqlCatalog& tables, ExecutionOptions options) {
  return sql::ExecuteScript(*this, sql_text, tables, options);
}

Query Session::Sql(std::string_view sql_text, std::initializer_list<Value> params, const SqlCatalog& tables) const {
  return Sql(sql_text, std::vector<Value>(params), tables);
}

SqlExecutionResult Session::Execute(std::string_view sql_text, std::initializer_list<Value> params, const SqlCatalog& tables) {
  return Execute(sql_text, std::vector<Value>(params), tables, ExecutionOptions{});
}

SqlExecutionResult Session::Execute(std::string_view sql_text, std::initializer_list<Value> params, const SqlCatalog& tables,
                                    ExecutionOptions options) {
  return Execute(sql_text, std::vector<Value>(params), tables, options);
}

SqlExecutionResult Session::Execute(std::string_view sql_text, const std::vector<Value>& params, const SqlCatalog& tables) {
  return Execute(sql_text, params, tables, ExecutionOptions{});
}

SqlExecutionResult Session::Execute(std::string_view sql_text, const std::vector<Value>& params, const SqlCatalog& tables,
                                    ExecutionOptions options) {
  return sql::ExecuteScript(*this, sql_text, tables, options, {}, {params.begin(), params.end()});
}

}  // namespace quixote
