// End-to-end driver: stage 1 + 2 in one scan of both tables, then stage 3 in
// one or more extra scans that only keep rows of mismatched buckets, writing
// the result to a DiffSink (stage 4).
//
// Tables are given as lists of rescannable sources (one per split / partition /
// file). Partitions are processed in parallel; all per-partition state is merged
// at the end, so the driver is the same shape an engine's partial/final
// aggregation would be.
#pragma once

#include <cstdint>
#include <vector>

#include "nkdiff/cancel.h"
#include "nkdiff/fingerprint.h"
#include "nkdiff/hash.h"
#include "nkdiff/sink.h"
#include "nkdiff/types.h"

namespace nkdiff {

class TableSource {
 public:
  virtual ~TableSource() = default;
  // Restart from the first batch. Called before each scan.
  virtual void rewind() = 0;
  // Fills `out` with the next batch view; returns false at the end. The view must
  // stay valid until the next call to next() or rewind().
  virtual bool next(Batch& out) = 0;
};

// A source over batches already in memory.
class VectorSource : public TableSource {
 public:
  explicit VectorSource(const std::vector<OwnedBatch>* batches) : batches_(batches) {}
  void rewind() override { pos_ = 0; }
  bool next(Batch& out) override {
    if (pos_ >= batches_->size()) return false;
    out = (*batches_)[pos_++].view();
    return true;
  }

 private:
  const std::vector<OwnedBatch>* batches_;
  size_t pos_ = 0;
};

struct DiffOptions {
  // 2^bits buckets. Pick 2^bits well above the expected number of differing rows:
  // with d differing rows spread at random, about d buckets fail pruning, so the
  // fraction of data that reaches stage 3 is roughly d / 2^bits (see README).
  int bucket_bits = 16;
  HashOptions hash;
  PruneCheck prune = PruneCheck::kFull;
  bool disable_pruning = false;          // send every non-empty bucket to stage 3 (tests)
  size_t memory_budget_bytes = size_t{2} << 30;  // for stage 3 buffers per pass
  int threads = 1;
  // Keep stage 1 row hashes (8 bytes per row) and reuse them in stage 3 instead of
  // hashing again. Only valid if every source replays exactly the same batches, in
  // the same order, on rewind(); a batch whose row count differs is re-hashed.
  bool reuse_stage1_hashes = false;
};

struct DiffStats {
  uint64_t left_rows = 0, right_rows = 0;
  uint32_t buckets = 0, mismatched_buckets = 0;
  uint32_t passes = 0;                   // stage 3 scans
  uint64_t stage3_rows = 0;              // rows kept in stage 3 (both sides)
  uint64_t stage3_peak_bytes = 0;
  CancelStats cancel;
  double seconds_stage12 = 0, seconds_stage3 = 0;
  bool identical() const { return mismatched_buckets == 0; }
};

// Stage 1 + 2 only: hash every row and build the bucket fingerprint of one table.
Fingerprint fingerprint_table(const Schema& schema, const std::vector<TableSource*>& parts,
                              const DiffOptions& opt);

// Splits the mismatched buckets into passes whose estimated stage 3 memory fits
// the budget. A single bucket larger than the budget gets a pass of its own.
std::vector<std::vector<uint32_t>> plan_passes(const std::vector<uint32_t>& mismatched, const Fingerprint& left,
                                               const Fingerprint& right, double avg_row_bytes,
                                               size_t budget_bytes);

DiffStats diff_tables(const Schema& schema, const std::vector<TableSource*>& left,
                      const std::vector<TableSource*>& right, DiffSink& sink, const DiffOptions& opt);

}  // namespace nkdiff
