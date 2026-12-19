// Stage 3: multiset cancellation inside the buckets that failed pruning.
//
// Rows of the selected buckets are first appended to per-bucket buffers
// (sequential writes, one RowCollector per scanning thread). Then each bucket is
// cancelled on its own: a small open-addressing table, sized for that bucket
// only, so it stays in L2/L3 while it is processed. Left rows add +1, right rows
// add -1; rows whose net count is not zero are the diff.
//
// Exactness: a table entry matches only if the 64-bit hash AND the full canonical
// row bytes are equal. Two different rows with the same hash are kept apart and
// counted in CancelStats::hash_collisions. So stage 3 never merges different rows.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "nkdiff/hash.h"
#include "nkdiff/sink.h"
#include "nkdiff/types.h"

namespace nkdiff {

class RowCollector {
 public:
  // `buckets` are the bucket ids gathered in this pass (out of 2^bits).
  RowCollector(const Schema& schema, const HashOptions& opt, int bits, const std::vector<uint32_t>& buckets);

  // Adds the rows of `batch` whose bucket is selected. `hashes` are the row hashes
  // of the batch (from hash_rows). sign = +1 for left, -1 for right.
  void add(const Batch& batch, const uint64_t* hashes, int sign);

  size_t bytes_used() const { return bytes_used_; }
  uint64_t rows() const { return rows_; }

  struct Buffer {
    std::vector<uint64_t> hash;
    std::vector<int8_t> sign;
    std::vector<uint32_t> end;  // end offset of row i in `bytes`
    std::string bytes;
  };
  const std::vector<uint32_t>& buckets() const { return buckets_; }
  const Buffer& buffer(size_t slot) const { return buffers_[slot]; }

 private:
  const Schema& schema_;
  HashOptions opt_;
  int bits_;
  std::vector<uint32_t> buckets_;
  std::vector<int32_t> slot_of_bucket_;
  std::vector<Buffer> buffers_;
  size_t bytes_used_ = 0;
  uint64_t rows_ = 0;
};

struct CancelStats {
  uint64_t rows_in = 0;          // rows gathered from both sides
  uint64_t distinct_rows = 0;    // distinct rows seen across the buckets
  uint64_t hash_collisions = 0;  // probes where the hash matched but the row did not
  uint64_t diff_distinct = 0;    // distinct rows emitted
  uint64_t diff_left_rows = 0;   // sum of counts, left side
  uint64_t diff_right_rows = 0;  // sum of counts, right side
  void merge(const CancelStats& o);
};

// Cancels the rows gathered by all collectors (which must share the same bucket
// list) and emits every row with nonzero net count to `sink`, in bucket order.
// Buckets are cancelled in parallel on `threads` threads; the sink is called from
// the calling thread only.
CancelStats cancel_and_emit(const std::vector<const RowCollector*>& collectors, DiffSink& sink, int threads);

}  // namespace nkdiff
