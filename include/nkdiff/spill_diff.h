// Single-pass multiset diff ("grace hash" style): every row of both tables is read
// once, hashed, and appended to one of 2^k partitions chosen by the top bits of its
// hash. Partitions live in files under a spill directory (or in memory when no
// directory is given). finish() then cancels each partition on its own (+1 per left
// copy, -1 per right copy, rows compared by exact canonical bytes, so a hash
// collision never merges two different rows) and hands the rows whose net count is
// not zero to a DiffSink.
//
// Use this when the tables can be read only once, or when many rows differ. When
// few rows differ and the tables can be scanned twice, diff_tables() (diff.h) is
// cheaper: it compares bucket fingerprints first and keeps only mismatched buckets.
//
// Typical use:
//
//   SpillDiff d(schema, opts);
//   // any number of threads, one Feeder each:
//   auto f = d.feeder();
//   f.add(Side::LeftExtra, left_batch);    // the left table
//   f.add(Side::RightExtra, right_batch);  // the right table
//   f.close();
//   // after every feeder is closed:
//   d.finish(sink);                        // or finish(sink_factory) for one sink per partition
//
// The engine-side code only has to turn its own column batches into nkdiff::Batch
// views (types.h) and write the sink's rows back in its own format.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "nkdiff/hash.h"
#include "nkdiff/sink.h"
#include "nkdiff/types.h"

namespace nkdiff {

enum class SpillCompression : uint8_t {
  None,  // write rows as they are (fastest on a machine with few cores and a fast disk)
  LZ4,   // LZ4 blocks: spill files about half the size, ~2 core-seconds more CPU per GB spilled
};

struct SpillDiffOptions {
  // Directory for partition files; it must exist. Empty: keep partitions in memory.
  std::string spill_dir;
  // Number of partitions, a power of two. finish() holds one partition per thread
  // in memory at a time (twice its bytes, see sub_partition_bytes).
  int partitions = 64;
  // Threads used by finish(). 0: all hardware threads.
  int threads = 0;
  HashOptions hash;
  // A feeder writes a partition's buffered rows once they reach this many bytes.
  size_t flush_bytes = 64 << 10;
  // finish() regroups each partition into sub-partitions of about this many bytes
  // before cancelling, so a sub-partition's rows and hash table stay in cache. Each
  // thread then holds two copies of its current partition (as read and regrouped).
  size_t sub_partition_bytes = 512 << 10;
  // Compression of partition files (ignored when partitions are kept in memory).
  SpillCompression compression = SpillCompression::None;
};

struct SpillDiffStats {
  uint64_t rows_in[2] = {0, 0};        // rows fed: [0] left, [1] right
  uint64_t diff_rows[2] = {0, 0};      // extra copies per side
  uint64_t diff_distinct[2] = {0, 0};  // distinct differing rows per side
  uint64_t hash_collisions = 0;        // equal hashes, different rows (handled exactly)
  uint64_t spill_bytes = 0;            // bytes written to partitions (after compression)
  uint64_t spill_raw_bytes = 0;        // the same rows before compression
  int partitions = 0;
  double seconds_finish = 0;
};

// Picks a partition count (power of two, 16..4096) so that one partition per
// thread fits in `memory_budget` bytes, given an estimate of the spilled bytes.
int suggest_partitions(uint64_t estimated_spill_bytes, uint64_t memory_budget, int threads);

class SpillDiff {
 public:
  SpillDiff(Schema schema, SpillDiffOptions opts);
  ~SpillDiff();
  SpillDiff(const SpillDiff&) = delete;
  SpillDiff& operator=(const SpillDiff&) = delete;

  // Per-thread handle that hashes and buffers rows. Feeders can run concurrently.
  class Feeder {
   public:
    Feeder(Feeder&&) noexcept;
    Feeder& operator=(Feeder&&) noexcept;
    ~Feeder();  // closes if still open (errors are then lost; call close() to see them)
    // Adds every row of `batch` to the left table (Side::LeftExtra) or the right
    // table (Side::RightExtra). The batch's columns must match the schema.
    void add(Side side, const Batch& batch);
    // Writes the remaining buffered rows. Must be called before finish().
    void close();

   private:
    friend class SpillDiff;
    struct State;
    explicit Feeder(SpillDiff* owner);
    std::unique_ptr<State> s_;
  };

  Feeder feeder();

  // Cancels all partitions and emits the differing rows. Partitions run on
  // opts.threads threads; the single sink's calls are serialized (one partition's
  // rows at a time, in no fixed order). Call once, after all feeders are closed.
  SpillDiffStats finish(DiffSink& sink);

  // Same, with one sink per non-empty partition, created by `make_sink(partition)`
  // and used by one thread at a time (sinks of different partitions run in
  // parallel). Each sink gets begin(), reserve(rows), on_row()..., finish().
  using SinkFactory = std::function<std::unique_ptr<DiffSink>(int partition)>;
  SpillDiffStats finish(const SinkFactory& make_sink);

  const Schema& schema() const { return schema_; }
  const SpillDiffOptions& options() const { return opts_; }
  uint64_t spill_bytes() const;      // stored so far (after compression)
  uint64_t spill_raw_bytes() const;  // the same rows before compression

 private:
  struct Store;
  SpillDiffStats run_finish(const std::function<void(int, const std::function<void(DiffSink&)>&)>& emit);
  Schema schema_;
  SpillDiffOptions opts_;
  int pbits_ = 0;
  std::unique_ptr<Store> store_;
};

}  // namespace nkdiff
