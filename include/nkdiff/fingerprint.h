// Stage 2: hash bucketing and pruning.
//
// A row lands in bucket (hash >> (64 - bits)). Equal rows always share a bucket.
// Per bucket we keep four mergeable statistics:
//   count : number of rows
//   xr    : XOR of row hashes   (kept for compatibility with the original design)
//   sum   : sum of row hashes mod 2^64
//   msum  : sum of mix(hash) mod the prime 2^61 - 1
//
// Why not COUNT + XOR alone: XOR cancels every pair of equal hashes, so
// left {A, A} vs right {B, B} (or any change in a duplicate's count by an even
// number, combined with a balancing change) has equal COUNT and XOR. Sums do not
// cancel pairs. The second sum is taken mod a prime so that a duplicate count
// that changes by a power of two cannot hide in the low bits of a 2^64 sum.
//
// Two buckets are considered equal (pruned) only if all four statistics match.
// All statistics are associative and commutative, so engines can compute them as
// partial aggregates per split / thread / node and merge.
#pragma once

#include <cstdint>
#include <vector>

#include "nkdiff/hash.h"

namespace nkdiff {

constexpr uint64_t kMersenne61 = (1ULL << 61) - 1;

inline uint64_t mod61(uint64_t x) {
  x = (x & kMersenne61) + (x >> 61);
  return x >= kMersenne61 ? x - kMersenne61 : x;
}

inline uint32_t bucket_of(uint64_t h, int bits) {
  return bits == 0 ? 0u : static_cast<uint32_t>(h >> (64 - bits));
}

struct BucketStat {
  uint64_t count = 0;
  uint64_t xr = 0;
  uint64_t sum = 0;
  uint64_t msum = 0;

  void add(uint64_t h) {
    ++count;
    xr ^= h;
    sum += h;
    msum = mod61(msum + mod61(mix64(h ^ 0x2545f4914f6cdd1dULL)));
  }
  void merge(const BucketStat& o) {
    count += o.count;
    xr ^= o.xr;
    sum += o.sum;
    msum = mod61(msum + o.msum);
  }
  bool operator==(const BucketStat& o) const {
    return count == o.count && xr == o.xr && sum == o.sum && msum == o.msum;
  }
  bool operator!=(const BucketStat& o) const { return !(*this == o); }
};

class Fingerprint {
 public:
  explicit Fingerprint(int bits = 12);
  int bits() const { return bits_; }
  size_t num_buckets() const { return buckets_.size(); }

  void add(const uint64_t* hashes, size_t n);
  void merge(const Fingerprint& other);

  const BucketStat& bucket(size_t i) const { return buckets_[i]; }
  BucketStat& bucket(size_t i) { return buckets_[i]; }
  uint64_t total_rows() const;

 private:
  int bits_;
  std::vector<BucketStat> buckets_;
};

// Which statistics to compare when pruning. kFull is the default;
// kCountXor reproduces the original design and exists to demonstrate its blind spot.
enum class PruneCheck { kFull, kCountXor };

// Buckets whose statistics differ between the two sides.
std::vector<uint32_t> mismatched_buckets(const Fingerprint& left, const Fingerprint& right,
                                         PruneCheck check = PruneCheck::kFull);

}  // namespace nkdiff
