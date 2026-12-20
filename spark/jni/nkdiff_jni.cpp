// JNI bridge between Spark executors and nkdiff::SpillDiff.
// One native handle per Spark task (one shuffle partition): Java fills plain
// primitive arrays in nkdiff's columnar layout (types.h), hands them over with
// add(), and after the partition is consumed reads the differing rows back as
// byte chunks of [side u8][count u64][len u32][encoded row] records.
#include <jni.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "nkdiff/keyed_diff.h"
#include "nkdiff/report.h"
#include "nkdiff/spill_diff.h"

namespace {

struct ChunkSink : nkdiff::DiffSink {
  std::vector<std::string>* chunks;
  size_t cap;
  explicit ChunkSink(std::vector<std::string>* c, size_t cap_bytes) : chunks(c), cap(cap_bytes) {}
  void on_row(nkdiff::Side side, uint64_t count, const char* enc, size_t len) override {
    if (chunks->empty() || chunks->back().size() + len + 13 > cap) {
      chunks->emplace_back();
      chunks->back().reserve(cap);
    }
    std::string& s = chunks->back();
    char hdr[13];
    hdr[0] = static_cast<char>(side == nkdiff::Side::LeftExtra ? 0 : 1);
    std::memcpy(hdr + 1, &count, 8);
    uint32_t l = static_cast<uint32_t>(len);
    std::memcpy(hdr + 9, &l, 4);
    s.append(hdr, 13);
    s.append(enc, len);
  }
};

struct Handle {
  nkdiff::Schema schema;
  std::unique_ptr<nkdiff::SpillDiff> diff;
  std::unique_ptr<nkdiff::SpillDiff::Feeder> feeder;
  std::vector<std::string> chunks;
  size_t next = 0;
};

void throw_java(JNIEnv* env, const char* msg) {
  jclass c = env->FindClass("java/lang/RuntimeException");
  if (c) env->ThrowNew(c, msg);
}

Handle* H(jlong h) { return reinterpret_cast<Handle*>(h); }

// ---- keyed diff ----------------------------------------------------------------
// Result records: [u8 op 'I'/'U'/'D'/'L'/'R' (L, R: duplicate-key row of that side)]
// [u64 count][u32 nchanged][u32 changed index...][u32 klen][u32 vlen][u32 clen][key][val][carry].
// A key-mode delete sent as a tombstone has vlen = clen = 0.
struct KeyedChunkSink : nkdiff::KeyedSink {
  std::vector<std::string>* chunks;
  size_t cap;
  bool tombstones, identity;
  KeyedChunkSink(std::vector<std::string>* c, size_t cap_bytes, bool tomb, bool ident)
      : chunks(c), cap(cap_bytes), tombstones(tomb), identity(ident) {}
  std::string& room(size_t n) {
    if (chunks->empty() || chunks->back().size() + n > cap) {
      chunks->emplace_back();
      chunks->back().reserve(std::max(cap, n));
    }
    return chunks->back();
  }
  static void u32(std::string& s, uint32_t v) { s.append(reinterpret_cast<const char*>(&v), 4); }
  void put(char op, uint64_t count, const nkdiff::KeyedRow& r, const uint32_t* ch, size_t nch, bool values) {
    const uint32_t vl = values ? r.val_len : 0, cl = values ? r.carry_len : 0;
    std::string& s = room(1 + 8 + 4 + 4 * nch + 12 + r.key_len + vl + cl);
    s.push_back(op);
    s.append(reinterpret_cast<const char*>(&count), 8);
    u32(s, static_cast<uint32_t>(nch));
    for (size_t i = 0; i < nch; ++i) u32(s, ch[i]);
    u32(s, r.key_len);
    u32(s, vl);
    u32(s, cl);
    s.append(r.key, r.key_len);
    if (values) {
      s.append(r.val, r.val_len);
      s.append(r.carry, r.carry_len);
    }
  }
  void on_insert(const nkdiff::KeyedRow& r, uint64_t c) override { put('I', c, r, nullptr, 0, true); }
  void on_delete(const nkdiff::KeyedRow& r, uint64_t c) override { put('D', c, r, nullptr, 0, identity || !tombstones); }
  void on_update(const nkdiff::KeyedRow&, const nkdiff::KeyedRow& b, const uint32_t* ch, size_t n) override {
    put('U', 1, b, ch, n, true);
  }
  void on_duplicate(int side, const nkdiff::KeyedRow& r) override { put(side == 0 ? 'L' : 'R', 1, r, nullptr, 0, true); }
};

struct KeyedHandle {
  std::unique_ptr<nkdiff::KeyedDiff> diff;
  std::unique_ptr<nkdiff::KeyedDiff::Feeder> feeder;
  std::vector<std::string> chunks;
  size_t next = 0;
};

KeyedHandle* KH(jlong h) { return reinterpret_cast<KeyedHandle*>(h); }

std::vector<jint> ints(JNIEnv* env, jintArray a) {
  std::vector<jint> v(static_cast<size_t>(env->GetArrayLength(a)));
  env->GetIntArrayRegion(a, 0, static_cast<jsize>(v.size()), v.data());
  return v;
}

std::string str(JNIEnv* env, jstring j) {
  if (!j) return "";
  const char* c = env->GetStringUTFChars(j, nullptr);
  std::string s(c);
  env->ReleaseStringUTFChars(j, c);
  return s;
}

std::vector<std::string> strs(JNIEnv* env, jobjectArray a) {
  std::vector<std::string> v;
  if (!a) return v;
  for (jsize i = 0; i < env->GetArrayLength(a); ++i) {
    auto e = static_cast<jstring>(env->GetObjectArrayElement(a, i));
    v.push_back(str(env, e));
    env->DeleteLocalRef(e);
  }
  return v;
}

std::string bytes_of(JNIEnv* env, jbyteArray a) {
  std::string s(static_cast<size_t>(env->GetArrayLength(a)), '\0');
  env->GetByteArrayRegion(a, 0, static_cast<jsize>(s.size()), reinterpret_cast<jbyte*>(s.data()));
  return s;
}

jbyteArray to_bytes(JNIEnv* env, const std::string& s) {
  jbyteArray a = env->NewByteArray(static_cast<jsize>(s.size()));
  if (a) env->SetByteArrayRegion(a, 0, static_cast<jsize>(s.size()), reinterpret_cast<const jbyte*>(s.data()));
  return a;
}

nkdiff::KeyedLayout layout_of(JNIEnv* env, jintArray types, jintArray roles, jobjectArray names) {
  nkdiff::Schema schema;
  for (jint t : ints(env, types)) schema.types.push_back(static_cast<nkdiff::Type>(t));
  schema.names = strs(env, names);
  std::vector<nkdiff::Role> rs;
  for (jint r : ints(env, roles)) rs.push_back(static_cast<nkdiff::Role>(r));
  return nkdiff::KeyedLayout(schema, rs);
}

// Pins the Java arrays of one batch (see NkNative.add), builds an nkdiff::Batch view
// over them and calls fn(batch). Errors are rethrown as Java exceptions.
template <typename Fn>
void with_batch(JNIEnv* env, const nkdiff::Schema& schema, jint rows, jobjectArray validity, jobjectArray values,
                jobjectArray offsets, jobjectArray data, Fn fn) {
  const size_t nc = schema.num_columns();
  // Collect local refs first: no other JNI calls are allowed inside critical regions.
  std::vector<jarray> v(nc), val(nc), off(nc), dat(nc);
  for (size_t i = 0; i < nc; ++i) {
    v[i] = static_cast<jarray>(env->GetObjectArrayElement(validity, (jsize)i));
    val[i] = static_cast<jarray>(env->GetObjectArrayElement(values, (jsize)i));
    off[i] = static_cast<jarray>(env->GetObjectArrayElement(offsets, (jsize)i));
    dat[i] = static_cast<jarray>(env->GetObjectArrayElement(data, (jsize)i));
  }
  struct Pin { jarray a; void* p; };
  std::vector<Pin> pins;
  auto pin = [&](jarray a) -> void* {
    if (!a) return nullptr;
    void* p = env->GetPrimitiveArrayCritical(a, nullptr);
    pins.push_back({a, p});
    return p;
  };
  std::string err;
  {
    nkdiff::Batch b;
    b.num_rows = static_cast<size_t>(rows);
    b.columns.resize(nc);
    for (size_t i = 0; i < nc; ++i) {
      nkdiff::Column& c = b.columns[i];
      c.type = schema.types[i];
      c.validity = static_cast<const uint8_t*>(pin(v[i]));
      if (c.type == nkdiff::Type::String) {
        c.offsets = static_cast<const int64_t*>(pin(off[i]));
        c.data = static_cast<const char*>(pin(dat[i]));
        if (!c.data) c.data = "";
      } else {
        c.values = pin(val[i]);
      }
    }
    try {
      fn(b);
    } catch (const std::exception& e) {
      err = e.what();
    }
  }
  for (auto it = pins.rbegin(); it != pins.rend(); ++it) env->ReleasePrimitiveArrayCritical(it->a, it->p, JNI_ABORT);
  for (size_t i = 0; i < nc; ++i) {
    if (v[i]) env->DeleteLocalRef(v[i]);
    if (val[i]) env->DeleteLocalRef(val[i]);
    if (off[i]) env->DeleteLocalRef(off[i]);
    if (dat[i]) env->DeleteLocalRef(dat[i]);
  }
  if (!err.empty()) throw_java(env, err.c_str());
}

}  // namespace

extern "C" {

JNIEXPORT jlong JNICALL Java_io_fastcompare_spark_NkNative_create(JNIEnv* env, jclass, jintArray types,
                                                                   jstring spill_dir, jint partitions) {
  try {
    auto h = std::make_unique<Handle>();
    jsize n = env->GetArrayLength(types);
    std::vector<jint> t(n);
    env->GetIntArrayRegion(types, 0, n, t.data());
    for (jint x : t) h->schema.types.push_back(static_cast<nkdiff::Type>(x));
    nkdiff::SpillDiffOptions opt;
    if (spill_dir) {
      const char* s = env->GetStringUTFChars(spill_dir, nullptr);
      opt.spill_dir = s;
      env->ReleaseStringUTFChars(spill_dir, s);
    }
    opt.partitions = partitions;
    opt.threads = 1;  // Spark already runs one task per core
    h->diff = std::make_unique<nkdiff::SpillDiff>(h->schema, opt);
    h->feeder = std::make_unique<nkdiff::SpillDiff::Feeder>(h->diff->feeder());
    return reinterpret_cast<jlong>(h.release());
  } catch (const std::exception& e) {
    throw_java(env, e.what());
    return 0;
  }
}

// validity[i]: byte[] (1 = value, 0 = NULL) or null for "no NULLs";
// values[i]: long[] / int[] / double[] / byte[] by type (null for String);
// offsets[i]: long[] (String only); data[i]: byte[] (String only).
// validity[i]: byte[] (1 = value, 0 = NULL) or null for "no NULLs";
// values[i]: long[] / int[] / double[] / byte[] by type (null for String);
// offsets[i]: long[] (String only); data[i]: byte[] (String only).
JNIEXPORT void JNICALL Java_io_fastcompare_spark_NkNative_add(JNIEnv* env, jclass, jlong h, jint side, jint rows,
                                                              jobjectArray validity, jobjectArray values,
                                                              jobjectArray offsets, jobjectArray data) {
  Handle* hd = H(h);
  with_batch(env, hd->schema, rows, validity, values, offsets, data, [&](const nkdiff::Batch& b) {
    hd->feeder->add(side == 0 ? nkdiff::Side::LeftExtra : nkdiff::Side::RightExtra, b);
  });
}

// Closes the input, cancels every partition and buffers the differing rows.
// Returns {rows_in_left, rows_in_right, diff_rows_left, diff_rows_right,
//          diff_distinct_left, diff_distinct_right, hash_collisions, spill_bytes}.
JNIEXPORT jlongArray JNICALL Java_io_fastcompare_spark_NkNative_finish(JNIEnv* env, jclass, jlong h,
                                                                       jint chunk_bytes) {
  Handle* hd = H(h);
  try {
    hd->feeder->close();
    hd->feeder.reset();
    ChunkSink sink(&hd->chunks, static_cast<size_t>(chunk_bytes));
    nkdiff::SpillDiffStats st = hd->diff->finish(sink);
    jlong out[8] = {(jlong)st.rows_in[0],       (jlong)st.rows_in[1],       (jlong)st.diff_rows[0],
                    (jlong)st.diff_rows[1],     (jlong)st.diff_distinct[0], (jlong)st.diff_distinct[1],
                    (jlong)st.hash_collisions,  (jlong)st.spill_bytes};
    jlongArray a = env->NewLongArray(8);
    env->SetLongArrayRegion(a, 0, 8, out);
    return a;
  } catch (const std::exception& e) {
    throw_java(env, e.what());
    return nullptr;
  }
}

// Next chunk of result records, or null when all were returned.
JNIEXPORT jbyteArray JNICALL Java_io_fastcompare_spark_NkNative_nextChunk(JNIEnv* env, jclass, jlong h) {
  Handle* hd = H(h);
  if (hd->next >= hd->chunks.size()) return nullptr;
  std::string s;
  s.swap(hd->chunks[hd->next++]);
  jbyteArray a = env->NewByteArray((jsize)s.size());
  if (a) env->SetByteArrayRegion(a, 0, (jsize)s.size(), reinterpret_cast<const jbyte*>(s.data()));
  return a;
}

JNIEXPORT void JNICALL Java_io_fastcompare_spark_NkNative_destroy(JNIEnv*, jclass, jlong h) { delete H(h); }

// on_duplicate: 0 fail, 1 separate, 2 multiset. group_column: input column or -1.
JNIEXPORT jlong JNICALL Java_io_fastcompare_spark_NkNative_keyedCreate(JNIEnv* env, jclass, jintArray types,
                                                                        jintArray roles, jobjectArray names,
                                                                        jstring spill_dir, jint partitions,
                                                                        jint on_duplicate, jint group_column) {
  try {
    auto h = std::make_unique<KeyedHandle>();
    nkdiff::KeyedDiffOptions opt;
    opt.spill_dir = str(env, spill_dir);
    opt.partitions = partitions;
    opt.threads = 1;
    opt.on_duplicate = static_cast<nkdiff::OnDuplicate>(on_duplicate);
    opt.group_column = group_column;
    h->diff = std::make_unique<nkdiff::KeyedDiff>(layout_of(env, types, roles, names), opt);
    h->feeder = std::make_unique<nkdiff::KeyedDiff::Feeder>(h->diff->feeder());
    return reinterpret_cast<jlong>(h.release());
  } catch (const std::exception& e) {
    throw_java(env, e.what());
    return 0;
  }
}

JNIEXPORT void JNICALL Java_io_fastcompare_spark_NkNative_keyedAdd(JNIEnv* env, jclass, jlong h, jint side, jint rows,
                                                                   jobjectArray validity, jobjectArray values,
                                                                   jobjectArray offsets, jobjectArray data) {
  KeyedHandle* hd = KH(h);
  with_batch(env, hd->diff->layout().schema, rows, validity, values, offsets, data,
             [&](const nkdiff::Batch& b) { hd->feeder->add(side, b); });
}

// Matches the partition. With rows = true the delta is buffered for keyedNextChunk.
// Returns the partition's statistics (KeyedDiffStats::serialize).
JNIEXPORT jbyteArray JNICALL Java_io_fastcompare_spark_NkNative_keyedFinish(JNIEnv* env, jclass, jlong h,
                                                                            jint chunk_bytes, jboolean rows,
                                                                            jboolean tombstones) {
  KeyedHandle* hd = KH(h);
  try {
    hd->feeder->close();
    hd->feeder.reset();
    nkdiff::KeyedDiffStats st;
    if (rows) {
      KeyedChunkSink sink(&hd->chunks, static_cast<size_t>(chunk_bytes), tombstones,
                          hd->diff->layout().identity_mode());
      st = hd->diff->finish(sink);
    } else {
      nkdiff::KeyedCountingSink sink;
      st = hd->diff->finish(sink);
    }
    return to_bytes(env, st.serialize());
  } catch (const std::exception& e) {
    throw_java(env, e.what());
    return nullptr;
  }
}

JNIEXPORT jbyteArray JNICALL Java_io_fastcompare_spark_NkNative_keyedNextChunk(JNIEnv* env, jclass, jlong h) {
  KeyedHandle* hd = KH(h);
  if (hd->next >= hd->chunks.size()) return nullptr;
  std::string s;
  s.swap(hd->chunks[hd->next++]);
  return to_bytes(env, s);
}

JNIEXPORT void JNICALL Java_io_fastcompare_spark_NkNative_keyedDestroy(JNIEnv*, jclass, jlong h) { delete KH(h); }

// Merges serialized statistics of many partitions into one.
JNIEXPORT jbyteArray JNICALL Java_io_fastcompare_spark_NkNative_mergeStats(JNIEnv* env, jclass, jobjectArray parts) {
  try {
    nkdiff::KeyedDiffStats all;
    for (jsize i = 0; i < env->GetArrayLength(parts); ++i) {
      auto b = static_cast<jbyteArray>(env->GetObjectArrayElement(parts, i));
      all.merge(nkdiff::KeyedDiffStats::deserialize(bytes_of(env, b)));
      env->DeleteLocalRef(b);
    }
    return to_bytes(env, all.serialize());
  } catch (const std::exception& e) {
    throw_java(env, e.what());
    return nullptr;
  }
}

// Report of merged statistics: {json, markdown} as UTF-8 bytes.
// longs: {left_bytes, right_bytes}; ints: {group_column, ckpt_year1, ckpt_later, retention_years};
// labels: {table, left, right, group_label}.
JNIEXPORT jobjectArray JNICALL Java_io_fastcompare_spark_NkNative_report(
    JNIEnv* env, jclass, jbyteArray stats, jintArray types, jintArray roles, jobjectArray names, jobjectArray labels,
    jlongArray longs, jintArray ints_arr, jdouble max_read, jobjectArray excluded) {
  try {
    nkdiff::KeyedDiffStats st = nkdiff::KeyedDiffStats::deserialize(bytes_of(env, stats));
    nkdiff::KeyedLayout layout = layout_of(env, types, roles, names);
    auto lab = strs(env, labels);
    lab.resize(4);
    jlong lv[2] = {0, 0};
    env->GetLongArrayRegion(longs, 0, 2, lv);
    auto iv = ints(env, ints_arr);
    nkdiff::ReportInput in;
    in.table = lab[0];
    in.left_label = lab[1];
    in.right_label = lab[2];
    in.group_label = lab[3];
    in.layout = &layout;
    in.left_bytes = static_cast<uint64_t>(lv[0]);
    in.right_bytes = static_cast<uint64_t>(lv[1]);
    in.group_column = iv.at(0);
    in.checkpoint_days_year1 = iv.at(1);
    in.checkpoint_days_later = iv.at(2);
    in.retention_years = iv.at(3);
    in.max_read_full = max_read;
    in.excluded = strs(env, excluded);
    in.seconds = st.seconds_finish;
    const std::string j = nkdiff::report_json(in, st), m = nkdiff::report_markdown(in, st);
    // UTF-8 bytes (decoded in Java): NewStringUTF would need modified UTF-8
    jobjectArray out = env->NewObjectArray(2, env->FindClass("[B"), nullptr);
    env->SetObjectArrayElement(out, 0, to_bytes(env, j));
    env->SetObjectArrayElement(out, 1, to_bytes(env, m));
    return out;
  } catch (const std::exception& e) {
    throw_java(env, e.what());
    return nullptr;
  }
}

}  // extern "C"
