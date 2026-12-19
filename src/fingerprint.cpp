#include "nkdiff/fingerprint.h"

#include <stdexcept>

namespace nkdiff {

Fingerprint::Fingerprint(int bits) : bits_(bits) {
  if (bits < 0 || bits > 24) throw std::invalid_argument("bucket bits must be in [0, 24]");
  buckets_.resize(size_t{1} << bits);
}

void Fingerprint::add(const uint64_t* hashes, size_t n) {
  BucketStat* b = buckets_.data();
  const int bits = bits_;
  for (size_t i = 0; i < n; ++i) b[bucket_of(hashes[i], bits)].add(hashes[i]);
}

void Fingerprint::merge(const Fingerprint& other) {
  if (other.bits_ != bits_) throw std::invalid_argument("fingerprint bucket bits differ");
  for (size_t i = 0; i < buckets_.size(); ++i) buckets_[i].merge(other.buckets_[i]);
}

uint64_t Fingerprint::total_rows() const {
  uint64_t n = 0;
  for (const auto& b : buckets_) n += b.count;
  return n;
}

std::vector<uint32_t> mismatched_buckets(const Fingerprint& left, const Fingerprint& right, PruneCheck check) {
  if (left.bits() != right.bits()) throw std::invalid_argument("fingerprint bucket bits differ");
  std::vector<uint32_t> out;
  for (size_t i = 0; i < left.num_buckets(); ++i) {
    const BucketStat& a = left.bucket(i);
    const BucketStat& b = right.bucket(i);
    bool differ = check == PruneCheck::kFull ? (a != b) : (a.count != b.count || a.xr != b.xr);
    if (differ) out.push_back(static_cast<uint32_t>(i));
  }
  return out;
}

}  // namespace nkdiff
