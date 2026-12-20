// Keyed diff ("delta"): compares two tables by row identity and reports inserts,
// deletes and updates (with the changed columns), as needed to store a daily full
// snapshot as a chain of changes.
//
// Every column has one of three roles:
//   Key     : the row identity. Rows of the two sides with equal key values are
//             matched (NULL equals NULL, -0.0 equals 0.0, NaN equals NaN).
//   Compare : compared between matched rows; a difference makes an update.
//   Carry   : neither matched nor compared, only handed to the sink (e.g. ETL
//             timestamps that should be kept in the output but not count as change).
//
// Two ways to use it:
//   * With a primary key: Key = the key columns, Compare = the rest (minus Carry).
//     One row per key per side gives insert (right only), delete (left only), update
//     (both, some Compare column differs) or unchanged. Keys that occur more than once
//     on a side are handled by KeyedDiffOptions::on_duplicate.
//   * Without a primary key: Key = every column that defines identity (all columns,
//     or all minus the excluded ones, which become Carry), no Compare columns. The
//     result is the multiset difference: for each distinct identity, the side with
//     more copies has that many extra rows, reported as inserts (right) or deletes
//     (left) with a count. There are no updates in this mode.
//
// Same single-pass grace-hash design as SpillDiff (spill_diff.h): rows are hashed by
// their key, spilled to 2^k partitions and every partition is matched on its own,
// so memory is bounded by one partition per thread.
#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "nkdiff/hash.h"
#include "nkdiff/sink.h"
#include "nkdiff/spill_diff.h"
#include "nkdiff/types.h"

namespace nkdiff {

enum class Role : uint8_t { Key = 0, Compare = 1, Carry = 2 };

// What to do with keys that have more than one row on a side (key mode only).
enum class OnDuplicate : uint8_t {
  Fail,      // throw from finish() at the first duplicated key
  Separate,  // hand every row of a duplicated key to on_duplicate(); no change is derived
  Multiset,  // inside the key, cancel rows that are equal in every Compare column;
             // the rest become deletes (left) and inserts (right), never updates
};

// Column roles split into three sub-schemas; every row is stored as three
// encodings (encode.h), one per role, in column order within the role.
struct KeyedLayout {
  Schema schema;                  // the full input schema
  std::vector<Role> roles;        // per input column
  std::vector<size_t> idx[3];     // input column indices of each role, in order
  Schema sub[3];                  // the sub-schema of each role (types and names)
  bool identity_mode() const { return idx[1].empty(); }

  KeyedLayout() = default;
  KeyedLayout(Schema schema, std::vector<Role> roles);
};

// One stored row: its three encodings.
struct KeyedRow {
  const char* key = nullptr;
  uint32_t key_len = 0;
  const char* val = nullptr;  // Compare columns
  uint32_t val_len = 0;
  const char* carry = nullptr;
  uint32_t carry_len = 0;
};

// Byte range of column `i` inside an encoding of `schema` (tag byte included).
void encoded_column(const Schema& schema, const char* enc, size_t i, const char** p, size_t* len);

// Where the delta goes. Calls come from one thread at a time.
class KeyedSink {
 public:
  virtual ~KeyedSink() = default;
  virtual void begin(const KeyedLayout& /*layout*/) {}
  virtual void reserve(size_t /*rows*/) {}
  // Right-only row (count > 1 only without a primary key: that many equal copies).
  virtual void on_insert(const KeyedRow& right, uint64_t count) = 0;
  // Left-only row. With a primary key it is the old row; a tombstone needs only its key.
  virtual void on_delete(const KeyedRow& left, uint64_t count) = 0;
  // Matched rows that differ in the listed Compare columns (indices into layout.idx[1]).
  virtual void on_update(const KeyedRow& left, const KeyedRow& right, const uint32_t* changed, size_t n) = 0;
  // A row of a duplicated key under OnDuplicate::Separate; side 0 = left, 1 = right.
  virtual void on_duplicate(int /*side*/, const KeyedRow& /*row*/) {}
  virtual void finish() {}
};

// Counts only.
class KeyedCountingSink : public KeyedSink {
 public:
  void on_insert(const KeyedRow&, uint64_t c) override { inserts += c; }
  void on_delete(const KeyedRow&, uint64_t c) override { deletes += c; }
  void on_update(const KeyedRow&, const KeyedRow&, const uint32_t*, size_t) override { ++updates; }
  void on_duplicate(int, const KeyedRow&) override { ++duplicates; }
  uint64_t inserts = 0, deletes = 0, updates = 0, duplicates = 0;
};

// Per-group counts for KeyedDiffOptions::group_column.
struct GroupCounts {
  uint64_t rows[2] = {0, 0};  // rows per side
  uint64_t inserts = 0, deletes = 0, updates = 0, unchanged = 0;
};

struct KeyedDiffStats {
  uint64_t rows_in[2] = {0, 0};
  // Row counts of the result. Inserts and deletes count rows (copies), not distinct rows.
  uint64_t inserts = 0, deletes = 0, updates = 0, unchanged = 0;
  uint64_t insert_distinct = 0, delete_distinct = 0;  // distinct rows among them
  // Key mode: rows with a NULL in any key column, per side.
  uint64_t null_key_rows[2] = {0, 0};
  // Keys (key mode) or identities (no-key mode) with more than one row on a side,
  // and the rows they hold.
  uint64_t dup_keys[2] = {0, 0}, dup_rows[2] = {0, 0};
  // Key mode, duplicated keys: rows routed to on_duplicate (Separate) or turned into
  // deletes/inserts (Multiset; already included in deletes/inserts above).
  uint64_t dup_separated_rows = 0;
  // Updates: per Compare column, how many updated rows changed it, and how many
  // updated rows changed only it.
  std::vector<uint64_t> col_changed, col_only_changed;
  // changed_hist[k] = updated rows that changed exactly k Compare columns.
  std::vector<uint64_t> changed_hist;
  // Sample of duplicated keys (decoded key values as text), at most 20.
  std::vector<std::string> dup_key_samples;
  // group_column: counts per encoded group value (decode with group_value_text()).
  std::map<std::string, GroupCounts> groups;
  uint64_t groups_overflow_rows = 0;  // rows of groups beyond max_groups, counted only in totals
  uint64_t hash_collisions = 0;
  uint64_t spill_bytes = 0, spill_raw_bytes = 0;
  int partitions = 0;
  double seconds_finish = 0;

  void merge(const KeyedDiffStats& o);
  // Compact binary form, for moving per-task stats between processes (Spark).
  std::string serialize() const;
  static KeyedDiffStats deserialize(const std::string& s);
};

struct KeyedDiffOptions {
  std::string spill_dir;  // empty: partitions in memory
  int partitions = 64;    // power of two
  int threads = 0;        // finish() threads; 0 = all
  HashOptions hash;
  size_t flush_bytes = 64 << 10;
  size_t sub_partition_bytes = 512 << 10;
  SpillCompression compression = SpillCompression::None;
  OnDuplicate on_duplicate = OnDuplicate::Fail;
  // Input column whose values group the counts in stats.groups (e.g. a month column);
  // -1 = none. Its value is taken from the right row when there is one, else the left.
  int group_column = -1;
  size_t max_groups = 10000;
};

class KeyedDiff {
 public:
  KeyedDiff(KeyedLayout layout, KeyedDiffOptions opts);
  ~KeyedDiff();
  KeyedDiff(const KeyedDiff&) = delete;
  KeyedDiff& operator=(const KeyedDiff&) = delete;

  class Feeder {
   public:
    Feeder(Feeder&&) noexcept;
    Feeder& operator=(Feeder&&) noexcept;
    ~Feeder();
    // side 0 = left (old), 1 = right (new). Columns as in layout.schema.
    void add(int side, const Batch& batch);
    void close();

   private:
    friend class KeyedDiff;
    struct State;
    explicit Feeder(KeyedDiff* owner);
    std::unique_ptr<State> s_;
  };

  Feeder feeder();

  // Matches every partition and emits the delta to one sink (calls serialized).
  KeyedDiffStats finish(KeyedSink& sink);
  // One sink per non-empty partition, used by one thread at a time.
  using SinkFactory = std::function<std::unique_ptr<KeyedSink>(int partition)>;
  KeyedDiffStats finish(const SinkFactory& make_sink);

  const KeyedLayout& layout() const { return layout_; }
  uint64_t spill_bytes() const;

 private:
  struct Store;
  KeyedDiffStats run_finish(const std::function<void(int, const std::function<void(KeyedSink&)>&)>& emit);
  KeyedLayout layout_;
  KeyedDiffOptions opts_;
  int pbits_ = 0;
  int group_role_ = -1;   // role and position of the group column
  size_t group_pos_ = 0;
  std::unique_ptr<Store> store_;
};

// Text of one encoded value (as stored in stats.groups or a key segment column):
// NULL -> "NULL", numbers in decimal, strings as they are.
std::string encoded_value_text(Type t, const char* p, size_t len);

}  // namespace nkdiff
