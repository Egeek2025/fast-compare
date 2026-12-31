#include "align.h"

#include <arrow/compute/api.h>

#include <algorithm>
#include <cctype>
#include <map>
#include <set>
#include <stdexcept>

namespace cp = arrow::compute;

namespace fastcmp {

namespace {

template <typename T>
T ok(arrow::Result<T> r, const std::string& what) {
  if (!r.ok()) throw std::runtime_error(what + ": " + r.status().ToString());
  return std::move(r).ValueUnsafe();
}

std::string lower(std::string s) {
  for (auto& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

enum class Kind { Int, Float, Bool, String, Binary, Decimal, Date, Timestamp, Time, Duration, Null, Unsupported };

Kind kind_of(const arrow::DataType& t) {
  using arrow::Type;
  switch (t.id()) {
    case Type::INT8: case Type::INT16: case Type::INT32: case Type::INT64:
    case Type::UINT8: case Type::UINT16: case Type::UINT32: case Type::UINT64:
      return Kind::Int;
    case Type::HALF_FLOAT: case Type::FLOAT: case Type::DOUBLE: return Kind::Float;
    case Type::BOOL: return Kind::Bool;
    case Type::STRING: case Type::LARGE_STRING: case Type::STRING_VIEW: return Kind::String;
    case Type::BINARY: case Type::LARGE_BINARY: case Type::BINARY_VIEW: case Type::FIXED_SIZE_BINARY:
      return Kind::Binary;
    case Type::DECIMAL32: case Type::DECIMAL64: case Type::DECIMAL128: case Type::DECIMAL256:
      return Kind::Decimal;
    case Type::DATE32: case Type::DATE64: return Kind::Date;
    case Type::TIMESTAMP: return Kind::Timestamp;
    case Type::TIME32: case Type::TIME64: return Kind::Time;
    case Type::DURATION: return Kind::Duration;
    case Type::NA: return Kind::Null;
    case Type::DICTIONARY: {
      const auto& d = static_cast<const arrow::DictionaryType&>(t);
      Kind k = kind_of(*d.value_type());
      return (k == Kind::String || k == Kind::Binary) ? k : Kind::Unsupported;
    }
    default: return Kind::Unsupported;
  }
}

std::shared_ptr<arrow::DataType> value_type(const std::shared_ptr<arrow::DataType>& t) {
  if (t->id() == arrow::Type::DICTIONARY) return static_cast<const arrow::DictionaryType&>(*t).value_type();
  return t;
}

arrow::TimeUnit::type finer(arrow::TimeUnit::type a, arrow::TimeUnit::type b) { return std::max(a, b); }

// Fills canon/phys/nk/rule for one column from its two source types.
void unify(ColumnPlan& c, bool csv[2], bool csv_strings) {
  if (csv_strings) {
    c.canon = arrow::utf8();
    c.phys = arrow::utf8();
    c.nk = nkdiff::Type::String;
    c.rule = "both sides CSV: compared as text";
    return;
  }
  // A CSV side has no type of its own: it is parsed into the other side's type.
  std::shared_ptr<arrow::DataType> t[2] = {value_type(c.type[0]), value_type(c.type[1])};
  if (csv[0]) t[0] = t[1];
  if (csv[1]) t[1] = t[0];
  Kind k[2] = {kind_of(*t[0]), kind_of(*t[1])};
  if (k[0] == Kind::Null) { t[0] = t[1]; k[0] = k[1]; }
  if (k[1] == Kind::Null) { t[1] = t[0]; k[1] = k[0]; }
  auto fail = [&](const std::string& why) {
    throw std::invalid_argument("column '" + c.name + "': " + why + " (left " + c.type[0]->ToString() +
                                ", right " + c.type[1]->ToString() + ")");
  };
  if (k[0] == Kind::Unsupported || k[1] == Kind::Unsupported) fail("type not supported");

  auto set = [&](std::shared_ptr<arrow::DataType> canon, std::shared_ptr<arrow::DataType> phys, nkdiff::Type nk,
                 std::string rule) {
    c.canon = std::move(canon);
    c.phys = std::move(phys);
    c.nk = nk;
    c.rule = std::move(rule);
  };

  if (k[0] == Kind::Null && k[1] == Kind::Null) return set(arrow::utf8(), arrow::utf8(), nkdiff::Type::String, "all NULL");

  if (k[0] == k[1]) {
    switch (k[0]) {
      case Kind::Int:
        if (t[0]->Equals(*t[1]))  // uint64 is hashed as its 64 bits (see convert_batch)
          return set(t[0], arrow::int64(), nkdiff::Type::Int64, "same integer type");
        if (t[0]->id() == arrow::Type::UINT64 || t[1]->id() == arrow::Type::UINT64)
          return set(arrow::decimal128(38, 0), arrow::utf8(), nkdiff::Type::String,
                     "uint64 and another integer: compared as decimal(38,0)");
        return set(arrow::int64(), arrow::int64(), nkdiff::Type::Int64, "integers widened to int64");
      case Kind::Float:
        if (t[0]->id() == arrow::Type::FLOAT && t[1]->id() == arrow::Type::FLOAT)
          return set(arrow::float32(), arrow::float64(), nkdiff::Type::Float64, "float32, compared exactly");
        return set(arrow::float64(), arrow::float64(), nkdiff::Type::Float64, "float64, compared exactly");
      case Kind::Bool: return set(arrow::boolean(), arrow::boolean(), nkdiff::Type::Bool, "boolean");
      case Kind::String: return set(arrow::utf8(), arrow::utf8(), nkdiff::Type::String, "string, compared byte by byte");
      case Kind::Binary: return set(arrow::binary(), arrow::binary(), nkdiff::Type::String, "binary, compared byte by byte");
      case Kind::Decimal: {
        int s = std::max(static_cast<const arrow::DecimalType&>(*t[0]).scale(),
                         static_cast<const arrow::DecimalType&>(*t[1]).scale());
        int p = std::max(static_cast<const arrow::DecimalType&>(*t[0]).precision(),
                         static_cast<const arrow::DecimalType&>(*t[1]).precision());
        if (p > 38) fail("decimal precision above 38 is not supported yet");
        return set(arrow::decimal128(38, s), arrow::utf8(), nkdiff::Type::String,
                   "decimal(38," + std::to_string(s) + "), compared by value");
      }
      case Kind::Date: return set(arrow::date32(), arrow::int32(), nkdiff::Type::Int32, "date (days)");
      case Kind::Timestamp: {
        const auto& a = static_cast<const arrow::TimestampType&>(*t[0]);
        const auto& b = static_cast<const arrow::TimestampType&>(*t[1]);
        auto unit = finer(a.unit(), b.unit());
        if (a.timezone().empty() && b.timezone().empty())
          return set(arrow::timestamp(unit), arrow::int64(), nkdiff::Type::Int64, "timestamp without time zone");
        return set(arrow::timestamp(unit, "UTC"), arrow::int64(), nkdiff::Type::Int64, "timestamp in UTC");
      }
      case Kind::Time: {
        auto unit_of = [](const arrow::DataType& x) { return static_cast<const arrow::TimeType&>(x).unit(); };
        auto unit = finer(unit_of(*t[0]), unit_of(*t[1]));
        if (unit < arrow::TimeUnit::MICRO) unit = arrow::TimeUnit::MICRO;
        return set(arrow::time64(unit), arrow::int64(), nkdiff::Type::Int64, "time of day");
      }
      case Kind::Duration: {
        auto unit = finer(static_cast<const arrow::DurationType&>(*t[0]).unit(),
                          static_cast<const arrow::DurationType&>(*t[1]).unit());
        return set(arrow::duration(unit), arrow::int64(), nkdiff::Type::Int64, "duration");
      }
      default: break;
    }
  }
  auto is = [&](Kind a, Kind b) { return (k[0] == a && k[1] == b) || (k[0] == b && k[1] == a); };
  if (is(Kind::Int, Kind::Float))
    return set(arrow::float64(), arrow::float64(), nkdiff::Type::Float64, "integer and float: compared as float64");
  if (is(Kind::Int, Kind::Decimal)) {
    const auto& d = static_cast<const arrow::DecimalType&>(k[0] == Kind::Decimal ? *t[0] : *t[1]);
    return set(arrow::decimal128(38, d.scale()), arrow::utf8(), nkdiff::Type::String,
               "integer and decimal: compared as decimal(38," + std::to_string(d.scale()) + ")");
  }
  if (is(Kind::String, Kind::Binary))
    return set(arrow::binary(), arrow::binary(), nkdiff::Type::String, "string and binary: compared as bytes");
  fail("types cannot be compared without an explicit rule");
}

struct Src {
  std::string orig, name;
  std::shared_ptr<arrow::DataType> type;
};

std::vector<Src> renamed(const arrow::Schema& s, const std::map<std::string, std::string>& rename) {
  std::vector<Src> out;
  for (const auto& f : s.fields()) {
    auto it = rename.find(f->name());
    out.push_back({f->name(), it == rename.end() ? f->name() : it->second, f->type()});
  }
  return out;
}

bool nested(const arrow::DataType& t) { return kind_of(t) == Kind::Unsupported && t.num_fields() > 0; }

}  // namespace

Plan build_plan(const Config& cfg, const Dataset& left, const Dataset& right) {
  Plan plan;
  bool csv[2] = {left.format() == Format::Csv, right.format() == Format::Csv};
  plan.csv_strings = csv[0] && csv[1];
  for (int s = 0; s < 2; ++s) {
    const auto& o = (s == 0 ? cfg.left : cfg.right).csv;
    // Default: an unquoted empty field or \N is NULL, a quoted "" is an empty string (how
    // Spark, pyarrow and DuckDB write CSV). strings_can_be_null: false is for Hive-style
    // text, where only \N means NULL and an empty field is an empty string.
    plan.csv_strings_null[s] = o.strings_can_be_null.value_or(true);
    if (csv[s] && !plan.csv_strings_null[s])
      for (const auto& t : o.null_values)
        if (!t.empty()) plan.csv_string_null_tokens[s].push_back(t);
  }

  auto key = [&](const std::string& n) { return cfg.case_insensitive ? lower(n) : n; };
  std::vector<Src> L = renamed(*left.schema(), cfg.rename_left);
  std::vector<Src> R = renamed(*right.schema(), cfg.rename_right);
  // Ignore entries are names or glob patterns (plat_*, *_etl_?).
  struct IgnoreSet {
    std::vector<std::string> pats;
    size_t count(const std::string& name) const {
      for (const auto& p : pats)
        if (glob_match(p, name)) return 1;
      return 0;
    }
  } ignore;
  for (const auto& n : cfg.ignore) ignore.pats.push_back(key(n));

  // Pair columns.
  std::vector<std::pair<int, int>> pairs;  // indexes into L, R
  if (cfg.match_by == "position") {
    // Ignored columns are dropped from each side first, by that side's own name.
    std::vector<int> li, ri;
    for (size_t i = 0; i < L.size(); ++i)
      if (!ignore.count(key(L[i].name))) li.push_back(static_cast<int>(i));
    for (size_t i = 0; i < R.size(); ++i)
      if (!ignore.count(key(R[i].name))) ri.push_back(static_cast<int>(i));
    if (li.size() != ri.size())
      throw std::invalid_argument("match_by position: left has " + std::to_string(li.size()) + " columns, right has " +
                                  std::to_string(ri.size()) + " (after ignore)");
    for (size_t i = 0; i < li.size(); ++i) pairs.push_back({li[i], ri[i]});
  } else if (cfg.match_by == "name") {
    std::map<std::string, int> rmap;
    for (size_t i = 0; i < R.size(); ++i) {
      if (!rmap.emplace(key(R[i].name), static_cast<int>(i)).second)
        throw std::invalid_argument("right side has two columns named '" + R[i].name + "'");
    }
    std::vector<std::string> only_left, only_right;
    std::set<int> used;
    for (size_t i = 0; i < L.size(); ++i) {
      auto it = rmap.find(key(L[i].name));
      if (it == rmap.end()) {
        if (!ignore.count(key(L[i].name))) only_left.push_back(L[i].name);
        continue;
      }
      pairs.push_back({static_cast<int>(i), it->second});
      used.insert(it->second);
    }
    for (size_t i = 0; i < R.size(); ++i)
      if (!used.count(static_cast<int>(i)) && !ignore.count(key(R[i].name))) only_right.push_back(R[i].name);
    if (cfg.compare.empty() && (!only_left.empty() || !only_right.empty())) {
      std::string msg = "columns found on one side only";
      for (auto& n : only_left) msg += " | left." + n;
      for (auto& n : only_right) msg += " | right." + n;
      throw std::invalid_argument(msg + " (add them to ignore, rename, or list compare columns)");
    }
  } else {
    throw std::invalid_argument("match_by must be name or position");
  }

  // Choose compared columns.
  std::map<std::string, std::pair<int, int>> by_name;
  for (auto& p : pairs) by_name[key(L[static_cast<size_t>(p.first)].name)] = p;
  std::vector<std::pair<int, int>> chosen;
  if (!cfg.compare.empty()) {
    for (const auto& n : cfg.compare) {
      auto it = by_name.find(key(n));
      if (it == by_name.end()) throw std::invalid_argument("compare column '" + n + "' is not on both sides");
      chosen.push_back(it->second);
    }
  } else {
    for (auto& p : pairs)
      if (!ignore.count(key(L[static_cast<size_t>(p.first)].name))) chosen.push_back(p);
  }

  for (auto& p : chosen) {
    const Src& a = L[static_cast<size_t>(p.first)];
    const Src& b = R[static_cast<size_t>(p.second)];
    if (nested(*a.type) || nested(*b.type)) {
      if (!cfg.compare.empty()) throw std::invalid_argument("column '" + a.name + "' is nested and cannot be compared");
      plan.skipped.push_back(a.name + ": nested type " + a.type->ToString() + ", not compared");
      continue;
    }
    ColumnPlan c;
    c.name = a.name;
    c.src[0] = a.orig;
    c.src[1] = b.orig;
    c.type[0] = a.type;
    c.type[1] = b.type;
    unify(c, csv, plan.csv_strings);
    c.out = c.canon;
    if (!plan.csv_strings) {
      std::shared_ptr<arrow::DataType> t[2] = {value_type(c.type[0]), value_type(c.type[1])};
      if (csv[0]) t[0] = t[1];
      if (csv[1]) t[1] = t[0];
      if (t[0]->id() == arrow::Type::NA) t[0] = t[1];
      if (t[1]->id() == arrow::Type::NA) t[1] = t[0];
      if (t[0]->Equals(*t[1]) && t[0]->id() != arrow::Type::NA && arrow::compute::CanCast(*c.canon, *t[0]))
        c.out = t[0];
    }
    plan.cols.push_back(std::move(c));
  }
  if (plan.cols.empty()) throw std::invalid_argument("no columns left to compare");

  arrow::FieldVector fields;
  for (auto& c : plan.cols) {
    for (const char* reserved : {"fc_op", "fc_side", "fc_count", "fc_changed"})
      if (lower(c.name) == reserved)
        throw std::invalid_argument("column '" + c.name + "' has the name of a column fastcmp adds; rename it, e.g. --rename " +
                                    c.name + "=" + c.name + "_src");
    plan.nk_schema.types.push_back(c.nk);
    plan.nk_schema.names.push_back(c.name);
    fields.push_back(arrow::field(c.name, c.out, true));
  }
  for (auto& f : marker_fields()) fields.push_back(f);
  plan.out_schema = arrow::schema(fields);
  return plan;
}

std::vector<std::string> Plan::source_columns(int side) const {
  std::vector<std::string> out;
  for (const auto& c : cols) out.push_back(c.src[side]);
  return out;
}

std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> Plan::csv_types(int side) const {
  std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> out;
  for (const auto& c : cols) {
    auto t = c.canon;
    // CSV parses decimals into the canonical decimal directly; everything else likewise.
    out[c.src[side]] = t;
  }
  return out;
}

nlohmann::json Plan::to_json() const {
  nlohmann::json j;
  j["csv_compared_as_text"] = csv_strings;
  for (const auto& c : cols) {
    j["columns"].push_back({{"name", c.name},
                            {"left", {{"column", c.src[0]}, {"type", c.type[0]->ToString()}}},
                            {"right", {{"column", c.src[1]}, {"type", c.type[1]->ToString()}}},
                            {"compared_as", c.canon->ToString()},
                            {"written_as", c.out->ToString()},
                            {"rule", c.rule}});
  }
  j["skipped"] = skipped;
  return j;
}

namespace {

std::shared_ptr<arrow::Array> cast(const std::shared_ptr<arrow::Array>& a, const std::shared_ptr<arrow::DataType>& to,
                                   const std::string& col) {
  if (a->type()->Equals(*to)) return a;
  auto r = cp::Cast(*a, to, cp::CastOptions::Safe());
  if (!r.ok()) throw std::runtime_error("column '" + col + "': cannot convert " + a->type()->ToString() + " to " +
                                       to->ToString() + ": " + r.status().ToString());
  return *r;
}

std::shared_ptr<arrow::Array> call(const std::string& fn, std::vector<arrow::Datum> args,
                                   const cp::FunctionOptions* opts = nullptr) {
  auto r = cp::CallFunction(fn, args, opts);
  if (!r.ok()) throw std::runtime_error(fn + ": " + r.status().ToString());
  return r->make_array();
}

}  // namespace

void convert_batch(const Plan& plan, const Config& cfg, int side, const arrow::RecordBatch& batch,
                   ConvertedBatch& out) {
  const size_t nc = plan.cols.size();
  out.arrays.resize(nc);
  out.valid_bytes.resize(nc);
  out.bool_bytes.resize(nc);
  out.offsets.resize(nc);
  out.view.num_rows = static_cast<size_t>(batch.num_rows());
  out.view.columns.assign(nc, nkdiff::Column{});
  for (size_t i = 0; i < nc; ++i) {
    const ColumnPlan& c = plan.cols[i];
    std::shared_ptr<arrow::Array> a = batch.column(static_cast<int>(i));
    if (a->type_id() == arrow::Type::DICTIONARY) a = cast(a, value_type(a->type()), c.name);
    // Naive timestamps read as local time in another zone.
    if (a->type_id() == arrow::Type::TIMESTAMP && c.canon->id() == arrow::Type::TIMESTAMP) {
      const auto& ts = static_cast<const arrow::TimestampType&>(*a->type());
      const auto& to = static_cast<const arrow::TimestampType&>(*c.canon);
      if (ts.timezone().empty() && !to.timezone().empty() && cfg.naive_timestamp_tz != "UTC") {
        cp::AssumeTimezoneOptions o(cfg.naive_timestamp_tz);
        a = call("assume_timezone", {a}, &o);
      }
    }
    if (!plan.csv_string_null_tokens[side].empty() && (a->type_id() == arrow::Type::STRING || a->type_id() == arrow::Type::LARGE_STRING)) {
      arrow::StringBuilder tb;
      for (const auto& t : plan.csv_string_null_tokens[side])
        if (!tb.Append(t).ok()) throw std::runtime_error("csv null tokens");
      std::shared_ptr<arrow::Array> tokens;
      if (!tb.Finish(&tokens).ok()) throw std::runtime_error("csv null tokens");
      cp::SetLookupOptions so(tokens);
      auto hit = call("is_in", {a}, &so);
      a = call("if_else", {hit, arrow::Datum(arrow::MakeNullScalar(a->type())), a});
    }
    a = cast(a, c.canon, c.name);
    if ((cfg.trim_strings || cfg.empty_as_null) && c.canon->id() == arrow::Type::STRING) {
      if (cfg.trim_strings) a = call("utf8_trim_whitespace", {a});
      if (cfg.empty_as_null) {
        auto empty = call("equal", {a, arrow::Datum(std::make_shared<arrow::StringScalar>(""))});
        a = call("if_else", {empty, arrow::Datum(arrow::MakeNullScalar(arrow::utf8())), a});
      }
    }
    // Canonical -> physical.
    switch (c.canon->id()) {
      case arrow::Type::DATE32:
        a = ok(a->View(arrow::int32()), "view date32");
        break;
      case arrow::Type::TIMESTAMP: case arrow::Type::TIME64: case arrow::Type::DURATION:
        a = ok(a->View(arrow::int64()), "view temporal");
        break;
      case arrow::Type::DECIMAL128:
        a = cast(a, arrow::utf8(), c.name);
        break;
      case arrow::Type::UINT64:  // same 64 bits: values above 2^63 are not in int64's range
        a = ok(a->View(arrow::int64()), "view uint64");
        break;
      default:
        a = cast(a, c.phys, c.name);
        break;
    }
    out.arrays[i] = a;

    const arrow::ArrayData& d = *a->data();
    nkdiff::Column& col = out.view.columns[i];
    col.type = c.nk;
    if (a->null_count() > 0) {
      auto& v = out.valid_bytes[i];
      v.resize(static_cast<size_t>(d.length));
      for (int64_t r = 0; r < d.length; ++r) v[static_cast<size_t>(r)] = a->IsValid(r) ? 1 : 0;
      col.validity = v.data();
    }
    switch (c.nk) {
      case nkdiff::Type::Int64: col.values = d.GetValues<int64_t>(1); break;
      case nkdiff::Type::Int32: col.values = d.GetValues<int32_t>(1); break;
      case nkdiff::Type::Float64: col.values = d.GetValues<double>(1); break;
      case nkdiff::Type::Bool: {
        auto& v = out.bool_bytes[i];
        v.resize(static_cast<size_t>(d.length));
        const auto& b = static_cast<const arrow::BooleanArray&>(*a);
        for (int64_t r = 0; r < d.length; ++r) v[static_cast<size_t>(r)] = b.Value(r) ? 1 : 0;
        col.values = v.data();
        break;
      }
      case nkdiff::Type::String: {
        auto& o = out.offsets[i];
        o.resize(static_cast<size_t>(d.length) + 1);
        const int32_t* src = d.GetValues<int32_t>(1);  // utf8 / binary: 32-bit offsets
        for (int64_t r = 0; r <= d.length; ++r) o[static_cast<size_t>(r)] = src[r];
        col.offsets = o.data();
        col.data = d.buffers[2] ? reinterpret_cast<const char*>(d.buffers[2]->data()) : "";
        break;
      }
    }
  }
}

std::shared_ptr<arrow::Array> to_canonical(const ColumnPlan& c, const std::shared_ptr<arrow::Array>& phys) {
  switch (c.canon->id()) {
    case arrow::Type::DATE32: case arrow::Type::TIMESTAMP: case arrow::Type::TIME64: case arrow::Type::DURATION:
      return ok(phys->View(c.canon), "view canonical");
    case arrow::Type::UINT64:
      return ok(phys->View(c.canon), "view uint64");
    default:
      return cast(phys, c.canon, c.name);
  }
}

std::shared_ptr<arrow::Array> to_output(const ColumnPlan& col, const std::shared_ptr<arrow::Array>& canon) {
  if (col.out->Equals(*canon->type())) return canon;
  auto r = arrow::compute::Cast(*canon, col.out, arrow::compute::CastOptions::Safe());
  if (!r.ok())
    throw std::runtime_error("column '" + col.name + "': cast to " + col.out->ToString() + ": " + r.status().ToString());
  return *r;
}

arrow::FieldVector marker_fields() {
  return {arrow::field("fc_op", arrow::utf8(), false), arrow::field("fc_side", arrow::utf8(), false),
          arrow::field("fc_count", arrow::int64(), false), arrow::field("fc_changed", arrow::utf8(), true)};
}

}  // namespace fastcmp
