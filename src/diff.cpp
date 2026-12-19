#include "nkdiff/diff.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <memory>
#include <thread>

#include "nkdiff/encode.h"

namespace nkdiff {

namespace {

double now_seconds() {
  using namespace std::chrono;
  return duration<double>(steady_clock::now().time_since_epoch()).count();
}

struct Task {
  TableSource* src;
  int sign;  // +1 left, -1 right
};

// Runs fn(thread_id, task) over all tasks on `threads` threads.
template <typename Fn>
void run_tasks(const std::vector<Task>& tasks, int threads, Fn fn) {
  std::atomic<size_t> next{0};
  auto worker = [&](int tid) {
    for (size_t i; (i = next.fetch_add(1)) < tasks.size();) fn(tid, tasks[i], i);
  };
  if (threads <= 1) {
    worker(0);
    return;
  }
  std::vector<std::thread> ts;
  for (int t = 0; t < threads; ++t) ts.emplace_back(worker, t);
  for (auto& t : ts) t.join();
}

std::vector<Task> make_tasks(const std::vector<TableSource*>& left, const std::vector<TableSource*>& right) {
  std::vector<Task> tasks;
  for (auto* s : left) tasks.push_back({s, +1});
  for (auto* s : right) tasks.push_back({s, -1});
  return tasks;
}

}  // namespace

Fingerprint fingerprint_table(const Schema& schema, const std::vector<TableSource*>& parts, const DiffOptions& opt) {
  std::vector<Task> tasks;
  for (auto* s : parts) tasks.push_back({s, +1});
  const int threads = std::max(1, opt.threads);
  std::vector<Fingerprint> local(static_cast<size_t>(threads), Fingerprint(opt.bucket_bits));
  run_tasks(tasks, threads, [&](int tid, const Task& t, size_t /*ti*/) {
    std::vector<uint64_t> h;
    Batch b;
    t.src->rewind();
    while (t.src->next(b)) {
      h.resize(b.num_rows);
      hash_rows(schema, b, opt.hash, h.data());
      local[static_cast<size_t>(tid)].add(h.data(), b.num_rows);
    }
  });
  Fingerprint fp(opt.bucket_bits);
  for (const auto& f : local) fp.merge(f);
  return fp;
}

std::vector<std::vector<uint32_t>> plan_passes(const std::vector<uint32_t>& mismatched, const Fingerprint& left,
                                               const Fingerprint& right, double avg_row_bytes,
                                               size_t budget_bytes) {
  std::vector<std::vector<uint32_t>> passes;
  std::vector<uint32_t> cur;
  double cur_bytes = 0;
  const double per_row = avg_row_bytes + 13.0;  // hash + end offset + sign
  for (uint32_t b : mismatched) {
    double est = static_cast<double>(left.bucket(b).count + right.bucket(b).count) * per_row;
    if (!cur.empty() && cur_bytes + est > static_cast<double>(budget_bytes)) {
      passes.push_back(std::move(cur));
      cur.clear();
      cur_bytes = 0;
    }
    cur.push_back(b);
    cur_bytes += est;
  }
  if (!cur.empty()) passes.push_back(std::move(cur));
  return passes;
}

DiffStats diff_tables(const Schema& schema, const std::vector<TableSource*>& left,
                      const std::vector<TableSource*>& right, DiffSink& sink, const DiffOptions& opt) {
  DiffStats st;
  const int threads = std::max(1, opt.threads);
  const std::vector<Task> tasks = make_tasks(left, right);

  // ---- Stage 1 + 2: one scan of both tables -------------------------------
  double t0 = now_seconds();
  std::vector<Fingerprint> lf(static_cast<size_t>(threads), Fingerprint(opt.bucket_bits));
  std::vector<Fingerprint> rf(static_cast<size_t>(threads), Fingerprint(opt.bucket_bits));
  std::vector<double> row_bytes(static_cast<size_t>(threads), 0.0);
  // Optional per-task, per-batch hash cache for stage 3.
  std::vector<std::vector<std::vector<uint64_t>>> cache(opt.reuse_stage1_hashes ? tasks.size() : 0);
  run_tasks(tasks, threads, [&](int tid, const Task& t, size_t ti) {
    std::vector<uint64_t> h;
    Batch b;
    t.src->rewind();
    bool sampled = false;
    while (t.src->next(b)) {
      h.resize(b.num_rows);
      hash_rows(schema, b, opt.hash, h.data());
      (t.sign > 0 ? lf : rf)[static_cast<size_t>(tid)].add(h.data(), b.num_rows);
      if (opt.reuse_stage1_hashes) cache[ti].push_back(h);
      if (!sampled && b.num_rows) {
        row_bytes[static_cast<size_t>(tid)] = std::max(row_bytes[static_cast<size_t>(tid)],
                                                       sample_encoded_row_bytes(schema, b));
        sampled = true;
      }
    }
  });
  Fingerprint L(opt.bucket_bits), R(opt.bucket_bits);
  for (int t = 0; t < threads; ++t) {
    L.merge(lf[static_cast<size_t>(t)]);
    R.merge(rf[static_cast<size_t>(t)]);
  }
  st.left_rows = L.total_rows();
  st.right_rows = R.total_rows();
  st.buckets = static_cast<uint32_t>(L.num_buckets());

  std::vector<uint32_t> mismatched;
  if (opt.disable_pruning) {
    for (uint32_t i = 0; i < L.num_buckets(); ++i)
      if (L.bucket(i).count + R.bucket(i).count > 0) mismatched.push_back(i);
  } else {
    mismatched = mismatched_buckets(L, R, opt.prune);
  }
  st.mismatched_buckets = static_cast<uint32_t>(mismatched.size());
  st.seconds_stage12 = now_seconds() - t0;

  sink.begin(schema);
  if (mismatched.empty()) {
    sink.finish();
    return st;
  }

  // ---- Stage 3: rescan, keep only rows of mismatched buckets, cancel ---------
  t0 = now_seconds();
  const double avg = *std::max_element(row_bytes.begin(), row_bytes.end());
  const auto passes = plan_passes(mismatched, L, R, avg, opt.memory_budget_bytes);
  for (const auto& pass : passes) {
    std::vector<std::unique_ptr<RowCollector>> cols;
    for (int t = 0; t < threads; ++t)
      cols.push_back(std::make_unique<RowCollector>(schema, opt.hash, opt.bucket_bits, pass));
    run_tasks(tasks, threads, [&](int tid, const Task& t, size_t ti) {
      std::vector<uint64_t> h;
      Batch b;
      t.src->rewind();
      size_t bi = 0;
      while (t.src->next(b)) {
        const uint64_t* hp;
        if (opt.reuse_stage1_hashes && bi < cache[ti].size() && cache[ti][bi].size() == b.num_rows) {
          hp = cache[ti][bi].data();
        } else {
          h.resize(b.num_rows);
          hash_rows(schema, b, opt.hash, h.data());
          hp = h.data();
        }
        ++bi;
        cols[static_cast<size_t>(tid)]->add(b, hp, t.sign);
      }
    });
    std::vector<const RowCollector*> view;
    uint64_t bytes = 0;
    for (auto& c : cols) {
      view.push_back(c.get());
      bytes += c->bytes_used();
      st.stage3_rows += c->rows();
    }
    st.stage3_peak_bytes = std::max<uint64_t>(st.stage3_peak_bytes, bytes);
    st.cancel.merge(cancel_and_emit(view, sink, threads));
    ++st.passes;
  }
  sink.finish();
  st.seconds_stage3 = now_seconds() - t0;
  return st;
}

}  // namespace nkdiff
