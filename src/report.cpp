#include "nkdiff/report.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <sstream>
#include <utility>

namespace nkdiff {

namespace {

std::string jstr(const std::string& s) {
  std::string o = "\"";
  for (unsigned char c : s) {
    switch (c) {
      case '"': o += "\\\""; break;
      case '\\': o += "\\\\"; break;
      case '\n': o += "\\n"; break;
      case '\r': o += "\\r"; break;
      case '\t': o += "\\t"; break;
      default:
        if (c < 0x20) {
          char b[8];
          std::snprintf(b, sizeof b, "\\u%04x", c);
          o += b;
        } else {
          o += static_cast<char>(c);
        }
    }
  }
  return o + "\"";
}

std::string jnum(double v) {
  if (!std::isfinite(v)) return "null";
  char b[32];
  std::snprintf(b, sizeof b, "%.12g", v);
  return b;
}

std::string jlist(const std::vector<std::string>& v) {
  std::string o = "[";
  bool first = true;
  for (const auto& s : v) {
    if (s == "__group") continue;  // the report's derived group column
    o += (first ? "" : ", ") + jstr(s);
    first = false;
  }
  return o + "]";
}

// Fixed-point text for people: fx(1602.75, 0) = "1,603", fx(1.96375, 2) = "1.96".
std::string fx(double v, int digits) {
  char b[64];
  std::snprintf(b, sizeof b, "%.*f", digits, v);
  std::string s(b), o;
  const size_t dot = s.find('.');
  const size_t int_end = dot == std::string::npos ? s.size() : dot;
  const size_t start = (s[0] == '-') ? 1 : 0;
  for (size_t i = 0; i < s.size(); ++i) {
    if (i > start && i < int_end && (int_end - i) % 3 == 0) o += ',';
    o += s[i];
  }
  return o;
}

double ratio(double a, double b) { return b > 0 ? a / b : 0.0; }

std::string pct(double f, int digits = 1) {
  char b[32];
  std::snprintf(b, sizeof b, "%.*f%%", digits, f * 100.0);
  return b;
}

std::string num(uint64_t v) {  // 12345678 -> 12,345,678
  std::string s = std::to_string(v), o;
  for (size_t i = 0; i < s.size(); ++i) {
    if (i && (s.size() - i) % 3 == 0) o += ',';
    o += s[i];
  }
  return o;
}

std::string bytes_text(double b) {
  const char* u[] = {"B", "KB", "MB", "GB", "TB", "PB"};
  int i = 0;
  while (b >= 1024 && i < 5) { b /= 1024; ++i; }
  char s[32];
  std::snprintf(s, sizeof s, i ? "%.1f %s" : "%.0f %s", b, u[i]);
  return s;
}

// Full-snapshot equivalents stored per year when a checkpoint is written every k days
// and the other days store only their changes (each `r` of a full snapshot).
double year_cost(int k, double r) {
  const double ckpts = std::ceil(365.0 / k);
  return ckpts + (365.0 - ckpts) * r;
}

struct ColRow {
  std::string name;
  uint64_t changed, only;
};

std::vector<ColRow> column_rows(const ReportInput& in, const KeyedDiffStats& st) {
  std::vector<ColRow> v;
  if (!in.layout) return v;
  const auto& names = in.layout->sub[1].names;
  for (size_t c = 0; c < names.size(); ++c)
    v.push_back({names[c], c < st.col_changed.size() ? st.col_changed[c] : 0,
                 c < st.col_only_changed.size() ? st.col_only_changed[c] : 0});
  std::stable_sort(v.begin(), v.end(), [](const ColRow& a, const ColRow& b) { return a.changed > b.changed; });
  return v;
}

std::vector<std::pair<std::string, GroupCounts>> group_rows(const ReportInput& in, const KeyedDiffStats& st) {
  std::vector<std::pair<std::string, GroupCounts>> v;
  if (!in.layout || in.group_column < 0) return v;
  const Type t = in.layout->schema.types[static_cast<size_t>(in.group_column)];
  for (const auto& [k, g] : st.groups) v.emplace_back(encoded_value_text(t, k.data(), k.size()), g);
  std::sort(v.begin(), v.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
  return v;
}

bool suspect_column(const ColRow& c, uint64_t updates) {
  return updates >= 100 && c.changed >= updates * 9 / 10;
}

}  // namespace

ReportFigures report_figures(const ReportInput& in, const KeyedDiffStats& st) {
  ReportFigures f;
  const bool identity = in.layout && in.layout->identity_mode();
  f.base_rows = st.rows_in[1] ? st.rows_in[1] : st.rows_in[0];
  const double base = static_cast<double>(f.base_rows);
  f.insert_rate = ratio(static_cast<double>(st.inserts), base);
  f.update_rate = ratio(static_cast<double>(st.updates), base);
  f.delete_rate = ratio(static_cast<double>(st.deletes), base);
  // Rows a daily change partition holds in full: inserts and updates with a key (a
  // delete is a key-only tombstone); inserts and deletes without one (a delete must
  // name the whole row).
  f.change_rate = identity ? f.insert_rate + f.delete_rate : f.insert_rate + f.update_rate;
  uint64_t changed_cols = 0;
  for (size_t k = 0; k < st.changed_hist.size(); ++k) changed_cols += k * st.changed_hist[k];
  f.avg_changed_columns = ratio(static_cast<double>(changed_cols), static_cast<double>(st.updates));
  f.full_bytes = static_cast<double>(in.right_bytes ? in.right_bytes : in.left_bytes);
  f.delta_bytes = f.full_bytes * f.change_rate;
  const double r = std::min(1.0, f.change_rate);
  const int years = std::max(1, in.retention_years);
  f.current_10y_full = 365.0 * years;
  f.plan_10y_full = year_cost(std::max(1, in.checkpoint_days_year1), r) +
                    (years - 1) * year_cost(std::max(1, in.checkpoint_days_later), r);
  f.saving = 1.0 - ratio(f.plan_10y_full, f.current_10y_full);
  f.suggested_checkpoint_days = 1;
  for (int k = 1; k <= 31; ++k)
    if (1.0 + (k - 1) * r <= in.max_read_full) f.suggested_checkpoint_days = k;
  return f;
}

std::string report_json(const ReportInput& in, const KeyedDiffStats& st) {
  const ReportFigures f = report_figures(in, st);
  const bool identity = in.layout && in.layout->identity_mode();
  std::ostringstream o;
  o << "{\n";
  o << "  \"table\": " << jstr(in.table) << ",\n";
  o << "  \"left\": " << jstr(in.left_label) << ",\n  \"right\": " << jstr(in.right_label) << ",\n";
  o << "  \"mode\": " << jstr(identity ? "identity" : "key") << ",\n";
  if (in.layout) {
    o << "  \"key_columns\": " << jlist(in.layout->sub[0].names) << ",\n";
    o << "  \"compared_columns\": " << jlist(in.layout->sub[1].names) << ",\n";
    o << "  \"carried_columns\": " << jlist(in.layout->sub[2].names) << ",\n";
  }
  o << "  \"excluded_patterns\": " << jlist(in.excluded) << ",\n";
  o << "  \"dropped_patterns\": " << jlist(in.dropped) << ",\n";
  o << "  \"rows\": {\"left\": " << st.rows_in[0] << ", \"right\": " << st.rows_in[1] << "},\n";
  o << "  \"inserts\": " << st.inserts << ",\n  \"updates\": " << st.updates << ",\n  \"deletes\": " << st.deletes
    << ",\n  \"unchanged\": " << st.unchanged << ",\n";
  o << "  \"insert_distinct\": " << st.insert_distinct << ",\n  \"delete_distinct\": " << st.delete_distinct << ",\n";
  o << "  \"rates\": {\"insert\": " << jnum(f.insert_rate) << ", \"update\": " << jnum(f.update_rate)
    << ", \"delete\": " << jnum(f.delete_rate) << ", \"change\": " << jnum(f.change_rate) << "},\n";
  if (in.duplicates_counted)
    o << "  \"key_quality\": {\"unique\": " << ((st.dup_keys[0] + st.dup_keys[1]) == 0 ? "true" : "false")
      << ", \"duplicate_keys\": {\"left\": " << st.dup_keys[0] << ", \"right\": " << st.dup_keys[1]
      << "}, \"duplicate_rows\": {\"left\": " << st.dup_rows[0] << ", \"right\": " << st.dup_rows[1] << "}";
  else
    o << "  \"key_quality\": {\"unique\": null, \"duplicate_keys\": null, \"duplicate_rows\": null";
  o << ", \"separated_rows\": " << st.dup_separated_rows << ", \"null_key_rows\": {\"left\": " << st.null_key_rows[0]
    << ", \"right\": " << st.null_key_rows[1] << "}, \"duplicate_key_samples\": " << jlist(st.dup_key_samples) << "},\n";
  o << "  \"avg_changed_columns_per_update\": " << jnum(f.avg_changed_columns) << ",\n";
  o << "  \"changed_columns_histogram\": [";
  for (size_t k = 0; k < st.changed_hist.size(); ++k) o << (k ? ", " : "") << st.changed_hist[k];
  o << "],\n";
  const uint64_t matched = st.updates + st.unchanged;
  o << "  \"columns\": [";
  bool first = true;
  for (const auto& c : column_rows(in, st)) {
    o << (first ? "\n" : ",\n") << "    {\"name\": " << jstr(c.name) << ", \"changed\": " << c.changed
      << ", \"rate_of_matched\": " << jnum(ratio(static_cast<double>(c.changed), static_cast<double>(matched)))
      << ", \"share_of_updates\": " << jnum(ratio(static_cast<double>(c.changed), static_cast<double>(st.updates)))
      << ", \"only_changed\": " << c.only << ", \"suspect_noise\": " << (suspect_column(c, st.updates) ? "true" : "false")
      << "}";
    first = false;
  }
  o << (first ? "],\n" : "\n  ],\n");
  if (in.group_column >= 0) {
    o << "  \"group_by\": " << jstr(in.group_label) << ",\n  \"groups\": [";
    first = true;
    for (const auto& [k, g] : group_rows(in, st)) {
      o << (first ? "\n" : ",\n") << "    {\"value\": " << jstr(k) << ", \"rows_left\": " << g.rows[0]
        << ", \"rows_right\": " << g.rows[1] << ", \"inserts\": " << g.inserts << ", \"updates\": " << g.updates
        << ", \"deletes\": " << g.deletes << ", \"unchanged\": " << g.unchanged << "}";
      first = false;
    }
    o << (first ? "],\n" : "\n  ],\n");
    o << "  \"groups_overflow_rows\": " << st.groups_overflow_rows << ",\n";
  }
  o << "  \"storage\": {\"full_bytes\": " << jnum(f.full_bytes) << ", \"left_bytes\": " << in.left_bytes
    << ", \"right_bytes\": " << in.right_bytes << ", \"delta_bytes_estimate\": " << jnum(f.delta_bytes)
    << ", \"retention_years\": " << in.retention_years << ", \"checkpoint_days_year1\": " << in.checkpoint_days_year1
    << ", \"checkpoint_days_later\": " << in.checkpoint_days_later << ", \"current_full_equivalents\": "
    << jnum(f.current_10y_full) << ", \"plan_full_equivalents\": " << jnum(f.plan_10y_full)
    << ", \"saving\": " << jnum(f.saving) << ", \"max_read_full\": " << jnum(in.max_read_full)
    << ", \"suggested_checkpoint_days\": " << f.suggested_checkpoint_days << "},\n";
  o << "  \"hash_collisions\": " << st.hash_collisions << ",\n";
  o << "  \"seconds\": " << jnum(in.seconds) << "\n}\n";
  return o.str();
}

std::string report_markdown(const ReportInput& in, const KeyedDiffStats& st) {
  const ReportFigures f = report_figures(in, st);
  const bool identity = in.layout && in.layout->identity_mode();
  std::ostringstream o;
  auto join = [](const std::vector<std::string>& v) {
    std::string s;
    for (const auto& x : v)
      if (x != "__group") s += (s.empty() ? "" : ", ") + x;
    return s.empty() ? std::string("（无）") : s;
  };
  o << "# " << (in.table.empty() ? "比对分析" : in.table) << "\n\n";
  o << "- 左（旧）：" << in.left_label << "\n- 右（新）：" << in.right_label << "\n";
  if (in.layout) {
    if (identity)
      o << "- 比对方式：没有主键，按 " << in.layout->sub[0].names.size() << " 列整行作为身份（多重集合比对）\n";
    else
      o << "- 比对方式：按主键 " << join(in.layout->sub[0].names) << "，比较其余 " << in.layout->sub[1].names.size()
        << " 列\n";
    if (join(in.layout->sub[2].names) != "（无）") o << "- 不参与比较、只随行输出的列：" << join(in.layout->sub[2].names) << "\n";
  }
  if (!in.dropped.empty()) o << "- 完全去掉的列：" << join(in.dropped) << "\n";
  o << "\n## 结论\n\n";
  o << "每天要写进变更分区的行约占全量的 **" << pct(f.change_rate) << "**";
  if (f.full_bytes > 0) o << "（约 " << bytes_text(f.delta_bytes) << "，全量 " << bytes_text(f.full_bytes) << "）";
  o << "。按“近 1 年每 " << in.checkpoint_days_year1 << " 天一个检查点、之后每 " << in.checkpoint_days_later
    << " 天一个”存 " << in.retention_years << " 年，约需 " << fx(f.plan_10y_full, 0) << " 份全量，现在每天存全量是 "
    << fx(f.current_10y_full, 0) << " 份，**省 " << pct(f.saving) << "**。";
  o << "读某一天最多读 " << fx(in.max_read_full, 1) << " 份全量的话，检查点间隔可设到 " << f.suggested_checkpoint_days
    << " 天。\n";
  if (st.dup_keys[0] + st.dup_keys[1] > 0) {
    if (identity)
      o << "\n整行完全相同的重复行：左 " << num(st.dup_rows[0]) << " 行（" << num(st.dup_keys[0]) << " 组），右 "
        << num(st.dup_rows[1]) << " 行（" << num(st.dup_keys[1]) << " 组）。没有主键时它们按份数比对。\n";
    else
      o << "\n**主键不唯一**：左 " << num(st.dup_keys[0]) << " 个键共 " << num(st.dup_rows[0]) << " 行，右 "
        << num(st.dup_keys[1]) << " 个键共 " << num(st.dup_rows[1]) << " 行。例：" << join(st.dup_key_samples) << "\n";
  } else if (!identity) {
    o << "\n主键在两边都唯一。\n";
  }
  if (!identity && st.null_key_rows[0] + st.null_key_rows[1] > 0)
    o << "\n主键含 NULL 的行：左 " << num(st.null_key_rows[0]) << "，右 " << num(st.null_key_rows[1])
      << "（NULL 和 NULL 视为相同的键）。\n";

  o << "\n## 行数\n\n| | 行数 | 占新全量 |\n|---|---:|---:|\n";
  o << "| 左（旧） | " << num(st.rows_in[0]) << " | |\n| 右（新） | " << num(st.rows_in[1]) << " | |\n";
  o << "| 新增 | " << num(st.inserts) << " | " << pct(f.insert_rate) << " |\n";
  if (!identity) o << "| 修改 | " << num(st.updates) << " | " << pct(f.update_rate) << " |\n";
  o << "| 删除 | " << num(st.deletes) << " | " << pct(f.delete_rate) << " |\n";
  o << "| 未变 | " << num(st.unchanged) << " | " << pct(ratio(static_cast<double>(st.unchanged), static_cast<double>(f.base_rows))) << " |\n";

  if (!identity && st.updates > 0) {
    o << "\n## 修改行改了哪些列\n\n每条修改行平均改了 " << fx(f.avg_changed_columns, 2) << " 列。";
    o << "“只改了这一列”表示排除这一列后，这些行就不算修改。\n\n";
    o << "| 列 | 改动行数 | 占修改行 | 占匹配行 | 只改了这一列 | 备注 |\n|---|---:|---:|---:|---:|---|\n";
    const uint64_t matched = st.updates + st.unchanged;
    int shown = 0;
    for (const auto& c : column_rows(in, st)) {
      if (c.changed == 0) break;
      if (++shown > 40) { o << "| …… | | | | | |\n"; break; }
      o << "| " << c.name << " | " << num(c.changed) << " | " << pct(ratio(static_cast<double>(c.changed), static_cast<double>(st.updates)))
        << " | " << pct(ratio(static_cast<double>(c.changed), static_cast<double>(matched))) << " | " << num(c.only) << " | "
        << (suspect_column(c, st.updates) ? "几乎每条修改都改了它，像时间戳或平台字段，考虑排除" : "") << " |\n";
    }
    uint64_t never = 0;
    for (const auto& c : column_rows(in, st)) never += c.changed == 0;
    if (never) o << "\n另有 " << never << " 列在这两天之间没有变化。\n";
    o << "\n改动列数分布：";
    bool first = true;
    for (size_t k = 1; k < st.changed_hist.size(); ++k) {
      if (!st.changed_hist[k]) continue;
      o << (first ? "" : "，") << k << " 列 " << num(st.changed_hist[k]) << " 行";
      first = false;
    }
    o << "\n";
  }
  if (in.group_column >= 0) {
    o << "\n## 按 " << in.group_label << " 分组\n\n| 分组 | 新全量行数 | 新增 | 修改 | 删除 | 变化占比 |\n|---|---:|---:|---:|---:|---:|\n";
    for (const auto& [k, g] : group_rows(in, st)) {
      const double ch = identity ? static_cast<double>(g.inserts + g.deletes) : static_cast<double>(g.inserts + g.updates);
      o << "| " << k << " | " << num(g.rows[1]) << " | " << num(g.inserts) << " | " << num(g.updates) << " | "
        << num(g.deletes) << " | " << pct(ratio(ch, static_cast<double>(g.rows[1] ? g.rows[1] : g.rows[0]))) << " |\n";
    }
    if (st.groups_overflow_rows) o << "\n分组超过上限，另有 " << num(st.groups_overflow_rows) << " 行没有分组统计。\n";
  }
  o << "\n## 存储估算\n\n";
  o << "| 每 k 天一个检查点 | 每年（份全量） | 读一天最多（份全量） |\n|---:|---:|---:|\n";
  const double r = std::min(1.0, f.change_rate);
  for (int k : {1, 7, 14, 30}) o << "| " << k << " | " << fx(year_cost(k, r), 0) << " | " << fx(1.0 + (k - 1) * r, 1) << " |\n";
  o << "\n估算按变更分区大小 ≈ 变化行占比 × 全量大小；"
    << (identity ? "没有主键时删除要写整行。" : "删除只写主键（墓碑），忽略不计。") << "\n";
  return o.str();
}

}  // namespace nkdiff
