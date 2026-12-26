// SPDX-License-Identifier: MIT
// Names that only the SELECT list defines, resolved the way DuckDB resolves them:
// each is replaced by the expression it stands for before anything is bound.
#include <algorithm>
#include <functional>
#include <set>
#include <unordered_map>
#include <utility>

#include "sql/planner_internal.h"

namespace quixote::sql {
namespace {

// SELECT x + x AS a, a + a AS b, b + b AS c, ... doubles with every item.
constexpr size_t kMaxAliasNodes = 100'000;
// Each copy of a subquery is planned and joined on its own.
constexpr size_t kSubqueryNodes = 1000;

size_t CountNodes(const ExprAst& ast) {
  size_t n = ast.subquery ? kSubqueryNodes : 1;
  for (const auto& a : ast.args) n += CountNodes(a);
  if (ast.filter) n += CountNodes(*ast.filter);
  if (ast.window) {
    for (const auto& p : ast.window->partition_by) n += CountNodes(p);
    for (const auto& o : ast.window->order_by) n += CountNodes(o.expr);
  }
  return n;
}

uint32_t ChildDepth(const ExprAst& ast) {
  uint32_t depth = 0;
  for (const auto& a : ast.args) depth = std::max(depth, a.ast_depth);
  if (ast.filter) depth = std::max(depth, ast.filter->ast_depth);
  if (ast.window) {
    for (const auto& p : ast.window->partition_by) depth = std::max(depth, p.ast_depth);
    for (const auto& o : ast.window->order_by) depth = std::max(depth, o.expr.ast_depth);
  }
  return depth;
}

// Hidden columns are the planner's own, or repeat a visible one that USING merged.
bool HasName(const std::vector<ColumnRef>& cols, std::string_view folded) {
  return std::ranges::any_of(cols, [&](const ColumnRef& c) { return !c.hidden && c.folded_name == folded; }) ||
         FindUnread(cols, "", folded);
}

bool IsUnqualifiedName(const ExprAst& ast) {
  return ast.kind == ExprKind::Column && ast.qualifier.empty() && ast.physical.empty();
}

struct AliasRewriter {
  std::span<const SelectItemAst> items;
  const std::vector<ColumnRef>& input;
  // HAVING reads a group key before an alias, and an alias before a column that is
  // not grouped. Null elsewhere, where every input column comes first.
  std::function<bool(const ExprAst&)> grouped = {};
  size_t nodes = 0;

  // A nested subquery has its own scope and is not entered; its probe is.
  bool Rewrite(ExprAst& ast, bool in_aggregate = false) {
    detail::CheckStack(ast.nesting);
    if (IsUnqualifiedName(ast)) {
      const auto folded = detail::FoldAscii(ast.text);
      if (HasName(input, folded) && (in_aggregate || !grouped || grouped(ast))) return false;
      const ExprAst* alias = FindAlias(items, ast, input);
      if (!alias) return false;
      if ((nodes += CountNodes(*alias)) > kMaxAliasNodes)
        Fail(ast.pos, "SELECT aliases expand to an expression that is too large");
      ast = ExprAst(*alias);
      return true;
    }
    // GROUPING names a key as GROUP BY spelled it, and resolves that itself.
    if (ast.kind == ExprKind::Call && ast.text == "grouping") return false;
    const uint32_t before = ChildDepth(ast);
    in_aggregate = in_aggregate || IsAggregateCall(ast);
    bool changed = false;
    for (auto& a : ast.args) changed = Rewrite(a, in_aggregate) || changed;
    if (ast.filter) {
      ExprAst filter = *ast.filter;
      if (Rewrite(filter, true)) {
        ast.filter = std::make_shared<ExprAst>(std::move(filter));
        changed = true;
      }
    }
    if (ast.window) {
      WindowAst window = *ast.window;
      bool window_changed = false;
      for (auto& p : window.partition_by) window_changed = Rewrite(p, in_aggregate) || window_changed;
      for (auto& o : window.order_by) window_changed = Rewrite(o.expr, in_aggregate) || window_changed;
      if (window_changed) {
        ast.window = std::make_shared<WindowAst>(std::move(window));
        changed = true;
      }
    }
    if (changed) {
      // A named window can be deeper than the depth recorded before it was merged in.
      ast.ast_depth = (ast.ast_depth > before ? ast.ast_depth - before : 1) + ChildDepth(ast);
      if (ast.ast_depth > kMaxAstDepth) Fail(ast.pos, "SQL expression exceeds the depth limit");
      SetNesting(ast);
    }
    return changed;
  }
};

bool MentionsAlias(const ExprAst& ast, const std::vector<SelectItemAst>& items) {
  if (IsUnqualifiedName(ast)) {
    const auto folded = detail::FoldAscii(ast.text);
    return std::ranges::any_of(items, [&](const auto& it) { return detail::FoldAscii(it.alias) == folded; });
  }
  return std::ranges::any_of(ast.args, [&](const ExprAst& a) { return MentionsAlias(a, items); });
}

}  // namespace

const ExprAst* FindAlias(std::span<const SelectItemAst> items, const ExprAst& name,
                         const std::vector<ColumnRef>& input) {
  const auto folded = detail::FoldAscii(name.text);
  const ExprAst* found = nullptr;
  for (const auto& it : items) {
    if (it.alias.empty() || detail::FoldAscii(it.alias) != folded) continue;
    if (found && !AstStructurallyEqual(*found, it.expr, &input)) Fail(name.pos, "ambiguous alias: " + name.text);
    if (!found) found = &it.expr;
  }
  return found;
}

std::vector<bool> RepeatedOutputs(const std::vector<std::string>& names, const std::vector<SelectItemAst>& items,
                                  const std::vector<ColumnRef>& input) {
  std::unordered_map<std::string, size_t> first;
  std::vector<bool> repeats(names.size());
  for (size_t i = 0; i < names.size(); ++i) {
    const auto [it, added] = first.emplace(detail::FoldAscii(names[i]), i);
    repeats[i] = !added && AstStructurallyEqual(items[it->second].expr, items[i].expr, &input);
  }
  return repeats;
}

void RequireOneOutput(const ExprAst& key, bool distinct_on, const std::vector<std::string>& names,
                      const std::vector<bool>& repeats) {
  if (!IsUnqualifiedName(key)) return;
  const auto folded = detail::FoldAscii(key.text);
  std::optional<size_t> first;
  for (size_t i = 0; i < names.size(); ++i) {
    if (detail::FoldAscii(names[i]) != folded) continue;
    if (!first) {
      first = i;
    } else if (!repeats[i]) {
      const auto position = std::to_string(*first + 1);
      Fail(key.pos, "ambiguous alias: " + key.text + " is the name of outputs " + position + " and " +
                        std::to_string(i + 1) + "; use a position, as in " +
                        (distinct_on ? "DISTINCT ON (" + position + ")" : "ORDER BY " + position) +
                        ", or give them different aliases");
    }
  }
}

void ResolveItemAliases(std::vector<SelectItemAst>& items, const std::vector<ColumnRef>& input) {
  size_t nodes = 0;
  for (size_t i = 1; i < items.size(); ++i) {
    AliasRewriter rewriter{std::span(items).first(i), input, {}, nodes};
    rewriter.Rewrite(items[i].expr);
    nodes = rewriter.nodes;
  }
}

void ResolveAliases(ExprAst& expr, const std::vector<SelectItemAst>& items, const std::vector<ColumnRef>& input) {
  AliasRewriter{items, input}.Rewrite(expr);
}

// Whether GROUP BY groups by the input column `name`.
static bool IsGroupKey(const ExprAst& name, const std::vector<ColumnRef>& input, const std::vector<ExprAst>& group_keys) {
  auto resolve = [&](const ExprAst& c) -> const ColumnRef* {
    if (c.kind != ExprKind::Column) return nullptr;
    if (c.physical.empty()) return ResolveColumn(input, c.qualifier, c.text, c.pos, true);
    const auto it = std::ranges::find(input, c.physical, &ColumnRef::physical);
    return it == input.end() ? nullptr : &*it;
  };
  const ColumnRef* column = resolve(name);
  if (!column) return true;  // ambiguous: leave it to be reported
  return std::ranges::any_of(group_keys, [&](const ExprAst& key) {
    if (key.kind == ExprKind::Star)  // GROUP BY ALL over a star that is not expanded yet
      return key.qualifier.empty() || detail::FoldAscii(key.qualifier) == column->folded_qualifier;
    return resolve(key) == column;
  });
}

void ResolveHavingAliases(ExprAst& having, const std::vector<SelectItemAst>& items,
                          const std::vector<ColumnRef>& input, const std::vector<ExprAst>& group_keys) {
  AliasRewriter{items, input, [&](const ExprAst& name) { return IsGroupKey(name, input, group_keys); }}.Rewrite(having);
}

ExprAst ResolveWhereAliases(const SelectAst& sel, const std::vector<ColumnRef>& input) {
  ExprAst where = *sel.where;
  if (!MentionsAlias(where, sel.items)) return where;
  auto items = sel.items;
  ResolveItemAliases(items, input);
  ResolveAliases(where, items, input);
  return where;
}

// The expressions that `sel` groups by. The aliases in its items are resolved, and those in GROUP BY
// are resolved here. GROUP BY takes an alias only as a whole key.
static std::vector<ExprAst> ResolveGroupKeys(SelectAst& sel, const std::vector<ColumnRef>& input) {
  std::vector<ExprAst> keys;
  auto add_key = [&](ExprAst& g) {
    if (IsUnqualifiedName(g)) ResolveAliases(g, sel.items, input);
    if (g.kind == ExprKind::Number && !g.flag) {
      const int64_t at = ParseSqlInt64(g.text, g.pos);
      if (at >= 1 && static_cast<size_t>(at) <= sel.items.size()) keys.push_back(sel.items[at - 1].expr);
      return;
    }
    keys.push_back(g);
  };
  for (auto& g : sel.group_by) add_key(g);
  for (auto& set : sel.grouping_sets) for (auto& g : set) add_key(g);
  if (sel.group_by_all) for (const auto& it : sel.items) keys.push_back(it.expr);
  return keys;
}

SelectAst ResolveSubqueryAliases(const SelectAst& sel, const std::vector<ColumnRef>& input) {
  SelectAst out = sel;
  if (std::ranges::all_of(sel.items, [](const auto& it) { return it.alias.empty(); })) return out;
  ResolveItemAliases(out.items, input);
  if (out.where) ResolveAliases(*out.where, out.items, input);
  // DISTINCT ON takes a bare name as an output column.
  for (auto& d : out.distinct_on) if (!IsUnqualifiedName(d)) ResolveAliases(d, out.items, input);
  const auto group_keys = ResolveGroupKeys(out, input);
  for (auto& w : out.windows) {
    for (auto& p : w.spec.partition_by) ResolveAliases(p, out.items, input);
    for (auto& o : w.spec.order_by) ResolveAliases(o.expr, out.items, input);
  }
  if (out.having) ResolveHavingAliases(*out.having, out.items, input, group_keys);
  return out;
}

// Whether DuckDB finds `name` in a query around the SELECT being planned: a column, or an alias. It
// passes over an alias of a window function, and in WHERE also over one of an aggregate.
static bool NamedAround(const PlannerState& st, const ExprAst& name) {
  const auto folded = detail::FoldAscii(name.text);
  return std::ranges::any_of(st.outer_scopes, [&](const auto& scope) {
    if (HasName(*scope.columns, folded)) return true;
    if (!scope.select) return false;
    const auto& from = scope.select->from;
    if (HasName(from, folded)) return true;
    const auto named = [&](const SelectItemAst& it) { return detail::FoldAscii(it.alias) == folded; };
    auto items = scope.select->sel.items;
    if (std::ranges::none_of(items, named)) return false;
    ResolveItemAliases(items, from.empty() ? *scope.columns : from);  // the item can name another alias
    return std::ranges::any_of(items, [&](const auto& it) {
      return named(it) && !ContainsWindow(it.expr) && (!from.empty() || !ContainsAggregate(it.expr));
    });
  });
}

void RefuseHiddenAliases(const PlannerState& st, const SelectAst& sel, const std::vector<ColumnRef>& own) {
  if (st.outer_scopes.empty() || (!sel.having && !sel.qualify)) return;
  // Decide on the same items as PlanSelectQuery: a star can hold aggregates, and it shifts positions.
  const auto items = ExpandSelectStars(sel.items, own);
  enum class In { Having, Qualify, Aggregate };
  std::vector<std::pair<const ExprAst*, In>> todo;
  if (sel.having) todo.emplace_back(&*sel.having, In::Having);
  if (sel.qualify) todo.emplace_back(&*sel.qualify, In::Qualify);
  // An alias can stand for others, so read each expression once for each place.
  std::set<std::pair<const void*, In>> seen;
  std::optional<std::vector<ExprAst>> group_keys;  // rarely needed
  const auto grouped_column = [&](const ExprAst& name) {
    if (!group_keys) {
      SelectAst resolved = sel;
      resolved.items = items;
      ResolveItemAliases(resolved.items, own);
      group_keys = ResolveGroupKeys(resolved, own);
    }
    return IsGroupKey(name, own, *group_keys);
  };
  const auto read_name = [&](const ExprAst& name, In in) {
    const auto folded = detail::FoldAscii(name.text);
    // HAVING takes an alias before a column that is not grouped, and the others take the column.
    if (HasName(own, folded) && (in != In::Having || grouped_column(name))) return;
    const auto names_group = [&](const auto& set) {
      return std::ranges::any_of(set, [&](const ExprAst& g) {
        return IsUnqualifiedName(g) && detail::FoldAscii(g.text) == folded;
      });
    };
    if (in == In::Qualify && (names_group(sel.group_by) || std::ranges::any_of(sel.grouping_sets, names_group))) return;
    for (const auto& it : items) {
      if (detail::FoldAscii(it.alias) != folded) continue;
      if (in != In::Having && NamedAround(st, name)) {
        Fail(name.pos, "'" + name.text + "' is both an alias in this SELECT list and a name in a query around it, "
                       "which HAVING and QUALIFY do not support here; use another alias",
             ErrorCode::NotImplemented);
      }
      if (seen.emplace(&it.expr, in).second) todo.emplace_back(&it.expr, in);
    }
  };
  const auto read = [&](auto& self, const ExprAst& e, In in) -> void {
    detail::CheckStack(e.nesting);
    if (IsUnqualifiedName(e)) return read_name(e, in);
    if (e.kind == ExprKind::Call && e.text == "grouping") return;  // names keys, as in AliasRewriter
    if (IsAggregateCall(e)) in = In::Aggregate;
    for (const auto& a : e.args) self(self, a, in);
    if (e.filter) self(self, *e.filter, in);
    for (const WindowAst* w = e.window.get(); w && seen.emplace(w, in).second;) {
      for (const auto& p : w->partition_by) self(self, p, in);
      for (const auto& o : w->order_by) self(self, o.expr, in);
      const auto base = std::ranges::find_if(sel.windows, [&](const NamedWindowAst& named) {
        return !w->ref_name.empty() && detail::FoldAscii(named.name) == detail::FoldAscii(w->ref_name);
      });
      w = base == sel.windows.end() ? nullptr : &base->spec;
    }
  };
  while (!todo.empty()) {
    const auto [expr, in] = todo.back();
    todo.pop_back();
    read(read, *expr, in);
  }
}

std::vector<OrderAst> ExpandOrderByAll(const std::vector<OrderAst>& order_by, size_t outputs) {
  if (order_by.size() != 1 || order_by.front().expr.kind != ExprKind::Star) return order_by;
  std::vector<OrderAst> out(outputs, order_by.front());
  for (size_t i = 0; i < outputs; ++i) {
    out[i].expr.kind = ExprKind::Number;
    out[i].expr.text = std::to_string(i + 1);
  }
  return out;
}

}  // namespace quixote::sql
