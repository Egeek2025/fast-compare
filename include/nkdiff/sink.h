// Stage 4 interface: where the diff rows go.
//
// The core emits each distinct differing row once, with the side that has the
// extra copies and how many extra copies it has (the net multiset difference).
// A sink receives the canonical encoded row (see encode.h) so a server-side
// writer can forward bytes without decoding, or decode with decode_row().
//
// A sink's calls come from one thread at a time. diff_tables() calls it in bucket
// order; SpillDiff (spill_diff.h) calls it partition by partition.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <ostream>
#include <string>
#include <vector>

#include "nkdiff/encode.h"
#include "nkdiff/types.h"

namespace nkdiff {

enum class Side : uint8_t {
  LeftExtra = 0,   // row appears `count` more times in the left table
  RightExtra = 1,  // row appears `count` more times in the right table
};

const char* side_name(Side s);

class DiffSink {
 public:
  virtual ~DiffSink() = default;
  virtual void begin(const Schema& /*schema*/) {}
  // Hint: about this many more on_row() calls follow (may be called more than once).
  virtual void reserve(size_t /*rows*/) {}
  virtual void on_row(Side side, uint64_t count, const char* encoded, size_t len) = 0;
  virtual void finish() {}
};

struct DiffRow {
  Side side;
  uint64_t count;
  Row values;
};

// Keeps decoded rows in memory. For tests and small diffs.
class MemorySink : public DiffSink {
 public:
  void begin(const Schema& schema) override { schema_ = schema; }
  void on_row(Side side, uint64_t count, const char* encoded, size_t len) override;
  const std::vector<DiffRow>& rows() const { return rows_; }

 private:
  Schema schema_;
  std::vector<DiffRow> rows_;
};

// Writes CSV: side,count,<columns...>. NULL is written as \N (MySQL/ClickHouse
// TSV convention), strings are always double-quoted, so "" (empty) and \N (NULL)
// stay distinguishable.
class CsvSink : public DiffSink {
 public:
  explicit CsvSink(std::ostream& out) : out_(out) {}
  void begin(const Schema& schema) override;
  void on_row(Side side, uint64_t count, const char* encoded, size_t len) override;
  void finish() override { out_.flush(); }

 private:
  std::ostream& out_;
  Schema schema_;
};

// Rebuilds columnar batches of the result (schema = _side BOOL-as-int32,
// _count INT64, then the table's columns) and hands each full chunk to a
// callback. This is the shape a server-side bulk writer wants (stage 4).
class ColumnarSink : public DiffSink {
 public:
  using Callback = std::function<void(const Schema& out_schema, const OwnedBatch& chunk)>;
  ColumnarSink(size_t chunk_rows, Callback cb) : chunk_rows_(chunk_rows), cb_(std::move(cb)) {}
  void begin(const Schema& schema) override;
  void on_row(Side side, uint64_t count, const char* encoded, size_t len) override;
  void finish() override;
  static Schema output_schema(const Schema& table);

 private:
  void flush();
  size_t chunk_rows_;
  Callback cb_;
  Schema table_schema_, out_schema_;
  std::unique_ptr<OwnedBatch> chunk_;
};

// Counts only; cheapest sink, used by benchmarks.
class CountingSink : public DiffSink {
 public:
  void on_row(Side side, uint64_t count, const char*, size_t) override {
    if (side == Side::LeftExtra) { ++left_distinct; left_rows += count; }
    else { ++right_distinct; right_rows += count; }
  }
  uint64_t left_distinct = 0, right_distinct = 0, left_rows = 0, right_rows = 0;
};

}  // namespace nkdiff
