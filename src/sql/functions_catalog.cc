// SPDX-License-Identifier: MIT
// Built-in SQL function catalog and quixote_functions() table function.
#include "sql/functions_catalog.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "batch.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "memory.h"
#include "quixote/error.h"
#include "scan.h"
#include "table_function.h"

namespace quixote::sql {
namespace {

// Compact signature table for all built-in SQL functions.
// Format per line: <kind>|<names>|<params>|<return_type>
//   kind: S (Scalar), A (Aggregate), W (Window), T (Table)
//   names: comma-separated aliases sharing this signature
//   params: comma-separated entries of name:code, name:code? (optional), or *code (varargs)
//   codes:
//     generic: a=any n=numeric i=integer f=float t=text b=binary d=temporal v=interval l=list s=struct m=map g=lambda
//     concrete: B=boolean 8=int8 3=int32 I=int64 F=float64 U=utf8 D=date32 T=time64(us) P=timestamp(us) Z=timestamp(us, UTC)
constexpr std::string_view kBuiltinSignatures = R"(S|coalesce,greatest,least|value:a,*a|a
S|ifnull,nvl|value:a,fallback:a|a
S|nullif|a:a,b:a|a
S|if,iff|condition:B,then_value:a,else_value:a|a
S|typeof|value:a|U
S|grouping|*a|I
S|abs,floor,ceil,ceiling|value:n|n
S|abs|value:v|v
S|round,trunc|value:n,digits:i?|n
S|round_even,roundbankers|value:n,digits:i|n
S|sign|value:n|8
S|sqrt,ln,log10,log2,exp,sin,cos,tan,cot,asin,acos,atan,sinh,cosh,tanh,asinh,acosh,atanh,cbrt,degrees,radians|value:n|F
S|log|value:n|F
S|log|base:n,value:n|F
S|power,pow|base:n,exponent:n|F
S|mod|dividend:n,divisor:n|n
S|mod|dividend:v,divisor:v|v
S|atan2|y:n,x:n|F
S|isnan,isinf,isfinite|value:n|B
S|xor|a:i,b:i|i
S|gcd,greatest_common_divisor,lcm,least_common_multiple|a:i,b:i|I
S|pi||F
S|version||U
S|current_date,today||D
S|now||Z
S|year,month,day,hour,minute,second,dow,dayofweek,weekday,isodow,doy,dayofyear,week,weekofyear,quarter|value:d|I
S|millisecond,microsecond|value:d|I
S|day,hour,minute,second,millisecond,microsecond|value:v|I
S|epoch|value:d|F
S|epoch|value:v|F
S|date_part,datepart,extract|unit:t,value:d|n
S|date_part,datepart,extract|unit:t,value:v|n
S|date_trunc|unit:t,value:d|d
S|date_add|value:d,delta:v|d
S|date_add|delta:v,value:d|d
S|date_add|value:d,days:i|d
S|date_add|days:i,value:d|d
S|date_add|a:v,b:v|v
S|date_add|a:n,b:n|n
S|date_add_days|value:d,days:i|d
S|date_diff_days|end_date:d,start_date:d|I
S|date_diff,datediff|unit:t,start:d,end:d|I
S|dayname,monthname|value:d|U
S|last_day|value:d|D
S|strftime|value:d,format:t|U
S|strftime|format:t,value:d|U
S|strptime,try_strptime|value:t,format:t|d
S|make_date|year:i,month:i,day:i|D
S|make_time|hour:i,minute:i,second:n|T
S|make_timestamp|year:i,month:i,day:i,hour:i,minute:i,second:n|P
S|to_timestamp|seconds:n|Z
S|epoch_ms|ms:i|P
S|epoch_ms|value:d|I
S|time_bucket|width:v,value:d,origin:d?|d
S|time_bucket|width:v,value:d,offset:v|d
S|time_bucket|width:v,value:d,timezone:t|d
S|timezone|zone:t,value:d|d
S|to_years,to_quarters,to_months|count:i|v
S|to_weeks,to_days,to_hours,to_minutes,to_seconds,to_milliseconds,to_microseconds|count:n|v
S|length,char_length,character_length|value:t|I
S|length,char_length,character_length|value:l|I
S|octet_length,byte_length,strlen,bit_length|value:t|I
S|octet_length,byte_length,strlen,bit_length|value:b|I
S|lower,lcase,upper,ucase,reverse,initcap|value:t|t
S|trim,btrim,ltrim,rtrim|value:t,characters:t?|t
S|substring,substr|value:t,start:i,length:i?|t
S|concat|*a|U
S|concat|first:l,*l|l
S|concat_ws|separator:t,value:a,*a|U
S|replace|value:t,from:t,to:t|t
S|contains,starts_with,prefix,ends_with,suffix|value:t,pattern:t|B
S|string_split,str_split,split,string_to_array|value:t,separator:t|l
S|split_part|value:t,delimiter:t,index:i|t
S|left,right,repeat|value:t,count:i|t
S|lpad,rpad|value:t,length:i,pad:t?|t
S|strpos,instr|value:t,needle:t|I
S|position|needle:t,value:t|I
S|ascii|value:t|3
S|chr|code:i|U
S|translate|value:t,from:t,to:t|t
S|encode|value:t|b
S|decode|value:b|t
S|hex,to_hex|value:t|t
S|hex,to_hex|value:b|t
S|hex,to_hex|value:i|U
S|from_hex|hex:t|b
S|md5|value:t|t
S|md5|value:b|U
S|regexp_matches,regexp_like|value:t,pattern:t,options:t?|B
S|regexp_extract|value:t,pattern:t,group:i?,options:t?|t
S|regexp_extract|value:t,pattern:t,options:t|t
S|regexp_replace|value:t,pattern:t,replacement:t,options:t?|t
S|regexp_replace|value:t,pattern:t,replacement:t,all:B|t
S|list_value,list_pack|*a|l
S|struct_pack|field:a,*a|s
S|struct_field,struct_extract|value:s,field:t|a
S|struct_field,struct_extract|value:m,field:t|a
S|unnest,unlist|value:l|a
S|list_length,array_length,len|value:l|I
S|list_length,array_length,len|value:t|I
S|cardinality|value:l|I
S|cardinality|value:m|I
S|list_element,list_extract,array_extract|value:l,index:i|a
S|array_extract|value:t,index:i|t
S|list_slice,array_slice|value:l,start:i,stop:i|l
S|list_slice,array_slice|value:t,start:i,stop:i|t
S|list_contains,array_contains,list_has,array_has|list:l,value:a|B
S|list_position,list_indexof,array_position,array_indexof|list:l,value:a|I
S|list_concat,list_cat,array_concat,array_cat|first:l,*l|l
S|list_zip,array_zip|first:l,*l|l
S|list_zip,array_zip|first:l,truncate_longest:B|l
S|list_zip,array_zip|first:l,second:l,truncate_longest:B|l
S|list_prepend,array_prepend|value:a,list:l|l
S|array_push_front,list_append,array_append,array_push_back|list:l,value:a|l
S|flatten,list_distinct,array_distinct,list_reverse,array_reverse|value:l|l
S|list_sort,array_sort|value:l,order:t?,nulls:t?|l
S|list_reverse_sort,array_reverse_sort|value:l,nulls:t?|l
S|list_unique,array_unique,list_count|value:l|I
S|list_has_any,array_has_any,list_has_all,array_has_all|a:l,b:l|B
S|list_intersect,array_intersect|a:l,b:l|l
S|list_transform,list_apply,array_transform,array_apply,apply|value:l,fn:g|l
S|list_filter,array_filter,filter|value:l,predicate:g|l
S|array_to_string|value:l,separator:t|t
S|list_aggregate,list_aggr,array_aggregate,array_aggr,aggregate|value:l,aggregate:t,separator:t?|a
S|list_sum,list_avg,list_min,list_max,list_any_value,list_first,list_last|value:l|a
S|list_bool_and,list_bool_or|value:l|B
S|list_string_agg|value:l|t
S|list_string_agg|value:l|b
S|map||m
S|map|keys:l,values:l|m
S|map_keys,map_values,map_entries|value:m|l
S|map_from_entries|entries:l|m
S|map_contains|value:m,key:a|B
S|map_extract,element_at|value:m,key:a|a
S|range,generate_series|stop:i|l
S|range,generate_series|start:i,stop:i,step:i?|l
S|range,generate_series|start:d,stop:d,step:v|l
A|count|value:a|I
A|sum|value:n|n
A|sum|value:v|v
A|sum|value:B|I
A|avg|value:n|F
A|avg|value:v|v
A|min,max,any_value,first,last|value:a|a
A|bool_and,bool_or|value:B|B
A|stddev,stddev_samp,stddev_pop,var_samp,variance,var_pop|value:n|F
A|median|value:a|a
A|bit_and,bit_or,bit_xor|value:i|i
A|count_if,countif|condition:B|I
A|arg_max,argmax,max_by,arg_min,argmin,min_by|value:a,ordering:a|a
A|corr,covar_pop,covar_samp,regr_slope|y:n,x:n|F
A|regr_count|y:n,x:n|I
A|quantile,quantile_disc|value:a,fraction:n|a
A|quantile_cont|value:n,fraction:n|n
A|quantile_cont|value:d,fraction:n|d
A|quantile_cont|value:v,fraction:n|v
A|percentile_cont|fraction:n|n
A|percentile_cont|fraction:n|d
A|percentile_cont|fraction:n|v
A|percentile_disc|fraction:n|a
A|string_agg,group_concat,listagg|value:t,separator:t?|t
A|string_agg,group_concat,listagg|value:b,separator:t?|b
A|list,array_agg|value:a|l
W|row_number,rank,dense_rank||I
W|percent_rank,cume_dist||F
W|ntile|buckets:i|I
W|lag,lead|value:a,offset:i?,default:a?|a
W|first_value,last_value|value:a|a
W|nth_value|value:a,n:i|a
T|quixote_functions||
T|range,generate_series|stop:i|
T|range,generate_series|start:i,stop:i,step:i?|
T|range,generate_series|start:d,stop:d,step:v|
T|unnest|value:l|
T|read_parquet|path:t,binary_as_string:B?,union_by_name:B?|
T|read_parquet|paths:l,binary_as_string:B?,union_by_name:B?|
T|read_vortex|path:t|
T|read_vortex|paths:l|
)";

const char* DecodeType(char c) {
  static constexpr std::string_view kCodes = "aniftbdvlsmgB83IFUDTPZ";
  static constexpr const char* kNames[] = {
      "any", "numeric", "integer", "float", "text", "binary",
      "temporal", "interval", "list", "struct", "map", "lambda",
      "boolean", "int8", "int32", "int64", "float64", "utf8",
      "date32", "time64(us)", "timestamp(us)", "timestamp(us, UTC)",
  };
  const size_t idx = kCodes.find(c);
  return idx == std::string_view::npos ? "any" : kNames[idx];
}

// Nullable string_view: data == nullptr means SQL NULL.
struct TextCell {
  const char* data = nullptr;
  size_t size = 0;
  static TextCell Of(std::string_view s) { return {s.data(), s.size()}; }
  static TextCell Opt(const std::optional<std::string>& s) {
    return s ? TextCell{s->data(), s->size()} : TextCell{};
  }
};

template <typename CellAt>
detail::Column BuildUtf8Column(const std::shared_ptr<detail::QueryBudget>& budget, size_t count, CellAt&& cell_at) {
  size_t data_bytes = 0;
  bool any_null = false;
  for (size_t i = 0; i < count; ++i) {
    const TextCell cell = cell_at(i);
    if (cell.data) data_bytes += cell.size;
    else any_null = true;
  }
  if (data_bytes > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
    throw EngineError(ErrorCode::ResourceLimit, "quixote_functions() text column exceeds the 32-bit offset limit");
  auto offsets = detail::MutableBuffer::Allocate(budget, (count + 1) * sizeof(int32_t));
  auto values = detail::MutableBuffer::Allocate(budget, std::max<size_t>(1, data_bytes));
  auto* off = reinterpret_cast<int32_t*>(offsets.data());
  auto* val = reinterpret_cast<char*>(values.data());
  detail::Buffer validity;
  uint8_t* bits = nullptr;
  detail::MutableBuffer valid;
  if (any_null) {
    const size_t bitmap = (count + 7) / 8;
    valid = detail::MutableBuffer::Allocate(budget, std::max<size_t>(1, bitmap));
    std::memset(valid.data(), 0, bitmap);
    bits = reinterpret_cast<uint8_t*>(valid.data());
  }
  int32_t cur = 0;
  off[0] = 0;
  for (size_t i = 0; i < count; ++i) {
    const TextCell cell = cell_at(i);
    if (cell.data) {
      if (bits) bits[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
      if (cell.size) std::memcpy(val + cur, cell.data, cell.size);
      cur += static_cast<int32_t>(cell.size);
    }
    off[i + 1] = cur;
  }
  if (any_null) validity = std::move(valid).Freeze();
  return detail::Column{std::move(values).Freeze(), std::move(validity), 0, 0, std::move(offsets).Freeze(), 4};
}

detail::Column MakeListColumn(const std::shared_ptr<detail::QueryBudget>& budget, const Type& list_type,
                              detail::MutableBuffer offsets, size_t total, detail::Column child) {
  detail::Column out{{}, {}, 0, 0, std::move(offsets).Freeze(), 4};
  out.children = detail::NestedColumns::Make(budget, list_type, total, [&](size_t) { return std::move(child); });
  return out;
}

std::vector<FunctionParameter> PositionalParams(const std::vector<Type>& args) {
  std::vector<FunctionParameter> out;
  out.reserve(args.size());
  for (size_t i = 0; i < args.size(); ++i)
    out.push_back({"arg" + std::to_string(i + 1), args[i].ToString(), false});
  return out;
}

void PushRegistered(std::vector<FunctionInfo>& raw, std::vector<std::string>& keys,
                    const std::string& folded, std::string name, FunctionKind kind,
                    std::vector<FunctionParameter> params, std::optional<std::string> ret,
                    const FunctionMetadata& meta) {
  FunctionInfo info;
  info.name = std::move(name);
  info.kind = kind;
  info.origin = FunctionOrigin::Registered;
  info.parameters = std::move(params);
  info.return_type = std::move(ret);
  info.description = meta.description;
  info.examples = meta.examples;
  raw.push_back(std::move(info));
  keys.push_back(folded);
}

}  // namespace

std::vector<FunctionInfo> ListFunctions(const detail::CatalogSnapshot& snapshot) {
  std::vector<FunctionInfo> raw;
  std::vector<std::string> keys;
  raw.reserve(300);
  keys.reserve(300);

  size_t pos = 0;
  while (pos < kBuiltinSignatures.size()) {
    const size_t eol = kBuiltinSignatures.find('\n', pos);
    const std::string_view line =
        eol == std::string_view::npos ? kBuiltinSignatures.substr(pos) : kBuiltinSignatures.substr(pos, eol - pos);
    pos = eol == std::string_view::npos ? kBuiltinSignatures.size() : eol + 1;
    if (line.empty()) continue;

    const size_t p1 = line.find('|');
    const size_t p2 = line.find('|', p1 + 1);
    const size_t p3 = line.find('|', p2 + 1);
    const FunctionKind kind = line[0] == 'A' ? FunctionKind::Aggregate
                            : line[0] == 'W' ? FunctionKind::Window
                            : line[0] == 'T' ? FunctionKind::Table
                                             : FunctionKind::Scalar;
    const std::string_view names = line.substr(p1 + 1, p2 - p1 - 1);
    const std::string_view params_spec = line.substr(p2 + 1, p3 - p2 - 1);
    const std::string_view ret_spec = line.substr(p3 + 1);

    std::vector<FunctionParameter> params;
    std::optional<std::string> varargs;
    for (size_t ppos = 0; ppos < params_spec.size();) {
      const size_t comma = params_spec.find(',', ppos);
      const std::string_view tok =
          comma == std::string_view::npos ? params_spec.substr(ppos) : params_spec.substr(ppos, comma - ppos);
      ppos = comma == std::string_view::npos ? params_spec.size() : comma + 1;
      if (tok[0] == '*') {
        varargs = DecodeType(tok[1]);
        continue;
      }
      const size_t colon = tok.find(':');
      params.push_back({std::string(tok.substr(0, colon)), DecodeType(tok[colon + 1]), tok.back() == '?'});
    }
    std::optional<std::string> ret;
    if (!ret_spec.empty()) ret = DecodeType(ret_spec[0]);

    for (size_t npos = 0; npos < names.size();) {
      const size_t comma = names.find(',', npos);
      const std::string_view name =
          comma == std::string_view::npos ? names.substr(npos) : names.substr(npos, comma - npos);
      npos = comma == std::string_view::npos ? names.size() : comma + 1;
      if (kind == FunctionKind::Table && name.starts_with("read_")) {
        const auto fmt = name.substr(5);
        if (std::ranges::find(snapshot.enabled_formats, fmt) == snapshot.enabled_formats.end()) continue;
      }
      FunctionInfo info;
      info.name.assign(name);
      info.kind = kind;
      info.origin = FunctionOrigin::Builtin;
      info.parameters = params;
      info.varargs = varargs;
      info.return_type = ret;
      raw.push_back(std::move(info));
      keys.emplace_back(name);
    }
  }

  if (snapshot.functions) {
    for (const auto& [folded, fn] : *snapshot.functions)
      PushRegistered(raw, keys, folded, fn->name, FunctionKind::Scalar,
                     PositionalParams(fn->arguments), fn->result.ToString(), fn->metadata);
  }
  if (snapshot.aggregates) {
    for (const auto& [folded, agg] : *snapshot.aggregates)
      PushRegistered(raw, keys, folded, agg->name, FunctionKind::Aggregate,
                     PositionalParams(agg->function.arguments), agg->function.result.ToString(), agg->function.metadata);
  }
  if (snapshot.table_functions) {
    for (const auto& [folded, tf] : *snapshot.table_functions) {
      std::vector<FunctionParameter> params;
      params.reserve(tf->function.parameters.size());
      for (const auto& p : tf->function.parameters) params.push_back({p.name, p.type.ToString(), p.optional});
      PushRegistered(raw, keys, folded, tf->name, FunctionKind::Table,
                     std::move(params), std::nullopt, tf->function.metadata);
    }
  }

  // Sort integer indices instead of moving FunctionInfo structs inside std::sort.
  std::vector<size_t> order(raw.size());
  for (size_t i = 0; i < order.size(); ++i) order[i] = i;
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    if (keys[a] != keys[b]) return keys[a] < keys[b];
    if (raw[a].kind != raw[b].kind) return static_cast<uint8_t>(raw[a].kind) < static_cast<uint8_t>(raw[b].kind);
    return a < b;
  });

  std::vector<FunctionInfo> out;
  out.reserve(raw.size());
  for (size_t i : order) out.push_back(std::move(raw[i]));
  return out;
}

namespace {

constexpr const char* kKindNames[4] = {"scalar", "aggregate", "window", "table"};

Schema FunctionsSchema() {
  static constexpr const char* kColNames[10] = {
      "function_name", "function_type", "origin", "parameters", "parameter_types",
      "optional_parameters", "varargs", "return_type", "description", "examples",
  };
  const auto list_utf8 = Type::List(Type::Utf8);
  const auto list_bool = Type::List(Type::Boolean);
  Schema schema;
  schema.fields.reserve(10);
  for (size_t i = 0; i < 10; ++i) {
    const Type& t = (i == 3 || i == 4 || i == 9) ? list_utf8 : (i == 5 ? list_bool : Type::Utf8);
    schema.fields.push_back({kColNames[i], t, i >= 6 && i <= 8, {}});
  }
  return schema;
}

struct RowSlice {
  size_t begin = 0;
  size_t count = 0;
  std::span<const uint32_t> selection;
  size_t size() const { return count; }
  size_t operator[](size_t i) const { return begin + (selection.empty() ? i : selection[i]); }
};

detail::Column BuildFunctionColumn(const std::shared_ptr<detail::QueryBudget>& budget,
                                   const Schema& schema, const std::vector<FunctionInfo>& funcs,
                                   const RowSlice& rows, size_t col) {
  const size_t n = rows.size();
  constexpr size_t kMaxInt32 = static_cast<size_t>(std::numeric_limits<int32_t>::max());
  if (col == 3 || col == 4 || col == 9) {
    size_t total = 0;
    size_t data_bytes = 0;
    for (size_t i = 0; i < n; ++i) {
      const auto& f = funcs[rows[i]];
      if (col == 9) {
        total += f.examples.size();
        for (const auto& ex : f.examples) data_bytes += ex.size();
      } else {
        total += f.parameters.size();
        for (const auto& p : f.parameters) data_bytes += (col == 3 ? p.name.size() : p.type.size());
      }
    }
    if (total > kMaxInt32)
      throw EngineError(ErrorCode::ResourceLimit, "quixote_functions() list column exceeds the 32-bit offset limit");
    if (data_bytes > kMaxInt32)
      throw EngineError(ErrorCode::ResourceLimit, "quixote_functions() text column exceeds the 32-bit offset limit");
    auto list_offsets = detail::MutableBuffer::Allocate(budget, (n + 1) * sizeof(int32_t));
    auto str_offsets = detail::MutableBuffer::Allocate(budget, (total + 1) * sizeof(int32_t));
    auto str_values = detail::MutableBuffer::Allocate(budget, std::max<size_t>(1, data_bytes));
    auto* list_off = reinterpret_cast<int32_t*>(list_offsets.data());
    auto* str_off = reinterpret_cast<int32_t*>(str_offsets.data());
    auto* str_val = reinterpret_cast<char*>(str_values.data());
    list_off[0] = 0;
    str_off[0] = 0;
    size_t item_idx = 0;
    int32_t cur = 0;
    auto write_text = [&](std::string_view s) {
      if (!s.empty()) std::memcpy(str_val + cur, s.data(), s.size());
      cur += static_cast<int32_t>(s.size());
      str_off[++item_idx] = cur;
    };
    for (size_t i = 0; i < n; ++i) {
      const auto& f = funcs[rows[i]];
      if (col == 9) {
        for (const auto& ex : f.examples) write_text(ex);
      } else {
        for (const auto& p : f.parameters) write_text(col == 3 ? std::string_view(p.name) : std::string_view(p.type));
      }
      list_off[i + 1] = static_cast<int32_t>(item_idx);
    }
    detail::Column child{std::move(str_values).Freeze(), {}, 0, 0, std::move(str_offsets).Freeze(), 4};
    return MakeListColumn(budget, schema.fields[col].type, std::move(list_offsets), total, std::move(child));
  }
  if (col == 5) {
    size_t total = 0;
    for (size_t i = 0; i < n; ++i) total += funcs[rows[i]].parameters.size();
    if (total > kMaxInt32)
      throw EngineError(ErrorCode::ResourceLimit, "quixote_functions() list column exceeds the 32-bit offset limit");
    auto list_offsets = detail::MutableBuffer::Allocate(budget, (n + 1) * sizeof(int32_t));
    const size_t bitmap = (total + 7) / 8;
    auto values = detail::MutableBuffer::Allocate(budget, std::max<size_t>(1, bitmap));
    if (bitmap) std::memset(values.data(), 0, bitmap);
    auto* list_off = reinterpret_cast<int32_t*>(list_offsets.data());
    auto* bits = reinterpret_cast<uint8_t*>(values.data());
    list_off[0] = 0;
    size_t bit_idx = 0;
    for (size_t i = 0; i < n; ++i) {
      for (const auto& p : funcs[rows[i]].parameters) {
        if (p.optional) bits[bit_idx >> 3] |= static_cast<uint8_t>(1u << (bit_idx & 7));
        ++bit_idx;
      }
      list_off[i + 1] = static_cast<int32_t>(bit_idx);
    }
    return MakeListColumn(budget, schema.fields[col].type, std::move(list_offsets), total,
                          detail::Column{std::move(values).Freeze()});
  }
  return BuildUtf8Column(budget, n, [&](size_t i) -> TextCell {
    const auto& f = funcs[rows[i]];
    if (col == 0) return TextCell::Of(f.name);
    if (col == 1) return TextCell::Of(kKindNames[static_cast<uint8_t>(f.kind)]);
    if (col == 2) return TextCell::Of(f.origin == FunctionOrigin::Builtin ? "builtin" : "registered");
    if (col == 6) return TextCell::Opt(f.varargs);
    if (col == 7) return TextCell::Opt(f.return_type);
    return TextCell::Opt(f.description);
  });
}

class FunctionsScanState final : public detail::ScanState {
 public:
  FunctionsScanState(const Schema& schema, const std::vector<FunctionInfo>& funcs,
                     std::shared_ptr<detail::QueryBudget> budget, const detail::ScanProjection& projection,
                     size_t contexts)
      : schema_(schema), funcs_(funcs), budget_(std::move(budget)),
        filtering_(projection.filtering), filters_(projection.filters), outputs_(projection.outputs),
        contexts_(contexts) {}

  detail::ScanResult Next(detail::QueryState&, size_t index, uint64_t max_rows, detail::ScanWork&) override {
    constexpr uint64_t kMaxBatchRows = 1024;
    auto& c = contexts_[index];
    c.first.clear();
    c.out.clear();
    size_t begin = next_row_.load(std::memory_order_relaxed);
    size_t count = 0;
    const uint64_t batch_cap = std::min<uint64_t>(max_rows, kMaxBatchRows);
    for (;;) {
      if (begin >= funcs_.size()) return {detail::ScanStatus::Finished, {}, 0, 0};
      count = static_cast<size_t>(std::min<uint64_t>(batch_cap, funcs_.size() - begin));
      if (next_row_.compare_exchange_weak(begin, begin + count, std::memory_order_relaxed)) break;
    }
    c.begin = begin;
    c.rows = count;
    const auto& cols = filtering_ ? filters_ : outputs_;
    const RowSlice slice{begin, count, {}};
    c.first.reserve(cols.size());
    for (size_t col : cols) c.first.push_back(BuildFunctionColumn(budget_, schema_, funcs_, slice, col));
    return {detail::ScanStatus::Ready, c.first, count, begin};
  }

  std::optional<std::span<const detail::Column>> BorrowOutput(size_t index, uint32_t) override {
    auto& c = contexts_[index];
    if (!filtering_) return std::span<const detail::Column>(c.first);
    c.out.clear();
    c.out.reserve(outputs_.size());
    const RowSlice slice{c.begin, c.rows, {}};
    for (size_t col : outputs_) c.out.push_back(BuildFunctionColumn(budget_, schema_, funcs_, slice, col));
    return std::span<const detail::Column>(c.out);
  }

  detail::ScanOutput Hydrate(size_t index, uint32_t, std::span<const uint32_t> selection) override {
    auto& c = contexts_[index];
    if (selection.empty()) {
      c.out.assign(outputs_.size(), detail::Column{});
      return {c.out, true};
    }
    c.out.clear();
    c.out.reserve(outputs_.size());
    const RowSlice slice{c.begin, selection.size(), selection};
    for (size_t col : outputs_) c.out.push_back(BuildFunctionColumn(budget_, schema_, funcs_, slice, col));
    return {c.out, true};
  }

 private:
  struct alignas(64) Context {
    size_t begin = 0, rows = 0;
    std::vector<detail::Column> first, out;
  };
  const Schema& schema_;
  const std::vector<FunctionInfo>& funcs_;
  std::shared_ptr<detail::QueryBudget> budget_;
  bool filtering_;
  std::vector<size_t> filters_, outputs_;
  std::atomic<size_t> next_row_{0};
  std::vector<Context> contexts_;
};

class FunctionsScanPlan final : public detail::ScanPlan {
 public:
  explicit FunctionsScanPlan(std::vector<FunctionInfo> funcs)
      : schema_(FunctionsSchema()), funcs_(std::move(funcs)) {}
  const Schema& schema() const override { return schema_; }
  const char* ProfileName() const override { return "Functions"; }
  bool IsInMemory() const override { return true; }
  std::optional<uint64_t> EstimatedRows() const override { return funcs_.size(); }
  std::unique_ptr<detail::ScanState> Open(std::shared_ptr<detail::QueryBudget> budget,
                                          const detail::ScanProjection& projection, size_t contexts,
                                          std::span<const detail::ScanKeyFilter>) const override {
    return std::make_unique<FunctionsScanState>(schema_, funcs_, std::move(budget), projection, contexts);
  }

 private:
  const Schema schema_;
  const std::vector<FunctionInfo> funcs_;
};

}  // namespace

std::shared_ptr<detail::ScanPlan> MakeFunctionsScan(const detail::CatalogSnapshot& snapshot) {
  return std::make_shared<FunctionsScanPlan>(ListFunctions(snapshot));
}

}  // namespace quixote::sql
