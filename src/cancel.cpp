#include "nkdiff/cancel.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <stdexcept>
#include <thread>

#include "nkdiff/encode.h"
#include "nkdiff/fingerprint.h"

namespace nkdiff {

RowCollector::RowCollector(const Schema& schema, const HashOptions& opt, int bits,
                           const std::vector<uint32_t>& buckets)
    : schema_(schema), opt_(opt), bits_(bits), buckets_(buckets) {
  slot_of_bucket_.assign(size_t{1} << bits, -1);
  for (size_t i = 0; i < buckets_.size(); ++i) slot_of_bucket_[buckets_[i]] = static_cast<int32_t>(i);
  buffers_.resize(buckets_.size());
}

void RowCollector::add(const Batch& batch, const uint64_t* hashes, int sign) {
  const int32_t* slots = slot_of_bucket_.data();
  for (size_t r = 0; r < batch.num_rows; ++r) {
    int32_t s = slots[bucket_of(hashes[r], bits_)];
    if (s < 0) continue;
    Buffer& b = buffers_[static_cast<size_t>(s)];
    size_t before = b.bytes.size();
    encode_row(schema_, batch, r, opt_.normalize_float, b.bytes);
    if (b.bytes.size() > UINT32_MAX) throw std::runtime_error("bucket buffer over 4 GiB; use more bucket bits");
    b.hash.push_back(hashes[r]);
    b.sign.push_back(static_cast<int8_t>(sign));
    b.end.push_back(static_cast<uint32_t>(b.bytes.size()));
    bytes_used_ += (b.bytes.size() - before) + sizeof(uint64_t) + sizeof(uint32_t) + 1;
    ++rows_;
  }
}

void CancelStats::merge(const CancelStats& o) {
  rows_in += o.rows_in;
  distinct_rows += o.distinct_rows;
  hash_collisions += o.hash_collisions;
  diff_distinct += o.diff_distinct;
  diff_left_rows += o.diff_left_rows;
  diff_right_rows += o.diff_right_rows;
}

namespace {

struct Entry {
  uint64_t hash;
  const char* ptr;  // nullptr = empty slot
  uint32_t len;
  int64_t net;
};

struct OutRow {
  const char* ptr;
  uint32_t len;
  int64_t net;
};

void cancel_bucket(const std::vector<const RowCollector*>& cols, size_t slot, std::vector<Entry>& table,
                   std::vector<OutRow>& out, CancelStats& st) {
  size_t n = 0;
  for (const RowCollector* c : cols) n += c->buffer(slot).hash.size();
  st.rows_in += n;
  if (n == 0) return;

  size_t cap = 16;
  while (cap < n * 2) cap <<= 1;
  table.assign(cap, Entry{0, nullptr, 0, 0});
  const size_t mask = cap - 1;

  for (const RowCollector* c : cols) {
    const RowCollector::Buffer& b = c->buffer(slot);
    const char* base = b.bytes.data();
    uint32_t start = 0;
    for (size_t i = 0; i < b.hash.size(); ++i) {
      const uint64_t h = b.hash[i];
      const char* p = base + start;
      const uint32_t len = b.end[i] - start;
      start = b.end[i];
      // Low bits for the probe: the high bits are the bucket id and identical here.
      size_t pos = static_cast<size_t>(mix64(h)) & mask;
      while (true) {
        Entry& e = table[pos];
        if (e.ptr == nullptr) {
          e = Entry{h, p, len, b.sign[i]};
          ++st.distinct_rows;
          break;
        }
        if (e.hash == h) {
          if (e.len == len && std::memcmp(e.ptr, p, len) == 0) {
            e.net += b.sign[i];
            break;
          }
          ++st.hash_collisions;  // same 64-bit hash, different row: keep both
        }
        pos = (pos + 1) & mask;
      }
    }
  }
  for (const Entry& e : table) {
    if (e.ptr && e.net != 0) out.push_back(OutRow{e.ptr, e.len, e.net});
  }
}

}  // namespace

CancelStats cancel_and_emit(const std::vector<const RowCollector*>& collectors, DiffSink& sink, int threads) {
  CancelStats total;
  if (collectors.empty()) return total;
  const size_t nslots = collectors[0]->buckets().size();
  for (const RowCollector* c : collectors) {
    if (c->buckets() != collectors[0]->buckets()) throw std::invalid_argument("collectors gathered different buckets");
  }

  std::vector<std::vector<OutRow>> results(nslots);
  std::vector<CancelStats> stats(static_cast<size_t>(std::max(1, threads)));
  std::atomic<size_t> next{0};
  auto worker = [&](size_t tid) {
    std::vector<Entry> table;
    for (size_t s; (s = next.fetch_add(1)) < nslots;) cancel_bucket(collectors, s, table, results[s], stats[tid]);
  };
  if (threads <= 1) {
    worker(0);
  } else {
    std::vector<std::thread> ts;
    for (int t = 0; t < threads; ++t) ts.emplace_back(worker, static_cast<size_t>(t));
    for (auto& t : ts) t.join();
  }
  for (const auto& s : stats) total.merge(s);

  for (size_t s = 0; s < nslots; ++s) {
    for (const OutRow& r : results[s]) {
      if (r.net > 0) {
        sink.on_row(Side::LeftExtra, static_cast<uint64_t>(r.net), r.ptr, r.len);
        ++total.diff_distinct;
        total.diff_left_rows += static_cast<uint64_t>(r.net);
      } else {
        sink.on_row(Side::RightExtra, static_cast<uint64_t>(-r.net), r.ptr, r.len);
        ++total.diff_distinct;
        total.diff_right_rows += static_cast<uint64_t>(-r.net);
      }
    }
  }
  return total;
}

}  // namespace nkdiff
