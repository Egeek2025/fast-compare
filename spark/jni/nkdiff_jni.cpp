// JNI bridge between Spark executors and nkdiff::SpillDiff.
// One native handle per Spark task (one shuffle partition): Java fills plain
// primitive arrays in nkdiff's columnar layout (types.h), hands them over with
// add(), and after the partition is consumed reads the differing rows back as
// byte chunks of [side u8][count u64][len u32][encoded row] records.
#include <jni.h>

#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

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
JNIEXPORT void JNICALL Java_io_fastcompare_spark_NkNative_add(JNIEnv* env, jclass, jlong h, jint side, jint rows,
                                                              jobjectArray validity, jobjectArray values,
                                                              jobjectArray offsets, jobjectArray data) {
  Handle* hd = H(h);
  const size_t nc = hd->schema.num_columns();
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
      c.type = hd->schema.types[i];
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
      hd->feeder->add(side == 0 ? nkdiff::Side::LeftExtra : nkdiff::Side::RightExtra, b);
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

}  // extern "C"
