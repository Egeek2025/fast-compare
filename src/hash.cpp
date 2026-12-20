#include "nkdiff/hash.h"

#include <cstring>
#include <stdexcept>
#include <type_traits>

// Hashes and the row encoding read and write integers with memcpy, i.e. in the
// machine's byte order. Every supported target (x86-64, aarch64) is little-endian,
// and tests/test_main.cpp pins golden hash values so any other target that builds
// must also produce the same numbers.
static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "nkdiff assumes a little-endian target");

// Runtime dispatch for the hash loop: on x86-64 the compiler emits an AVX-512, an
// AVX2 and a baseline copy of hash_rows() and the loader picks one for the CPU it
// runs on, so a portable build hashes as fast as a -march=native one. The results are
// bit-identical (integer math only; checked by the golden test). Other targets
// (aarch64 has NEON in its baseline) and NKDIFF_NATIVE builds use one copy.
#if defined(__x86_64__) && defined(__GNUC__) && !defined(NKDIFF_NO_DISPATCH) && !defined(__AVX2__)
#if defined(__clang__) || __GNUC__ >= 11
#define NKDIFF_HASH_CLONES __attribute__((target_clones("arch=x86-64-v4", "arch=x86-64-v3", "default")))
#else
// GCC 10 (el7's devtoolset-10) has no x86-64-vN levels; pick by ISA feature instead,
// which the resolver checks the same way on Intel and AMD.
#define NKDIFF_HASH_CLONES __attribute__((target_clones("avx512f", "avx2", "default")))
#endif
#else
#define NKDIFF_HASH_CLONES
#endif

namespace nkdiff {

uint64_t hash_bytes(const char* p, size_t n, uint64_t seed) {
  uint64_t a = mix64(seed ^ (n * 0x9e3779b97f4a7c15ULL + 0xa0761d6478bd642fULL));
  while (n >= 8) {
    uint64_t w;
    std::memcpy(&w, p, 8);
    a = mix64(a ^ w);  // mix64 is a bijection, so the state never collapses
    p += 8;
    n -= 8;
  }
  if (n) {
    uint64_t w = 0;
    std::memcpy(&w, p, n);
    a = mix64(a ^ w ^ 0xe7037ed1a0b428dbULL);
  }
  return a;
}

uint64_t column_seed(const HashOptions& opt, size_t col, Type t) {
  return mix64(opt.seed + (col + 1) * 0x9e3779b97f4a7c15ULL + static_cast<uint64_t>(t) * 0x632be59bd9b4e019ULL);
}

uint64_t column_null_seed(const HashOptions& opt, size_t col, Type t) {
  return mix64(column_seed(opt, col, t) ^ 0x8ebc6af09c88c6e3ULL);
}

namespace {

template <typename T>
inline uint64_t load_fixed(T v) {
  if constexpr (std::is_same_v<T, uint8_t>) return v != 0 ? 1 : 0;  // Bool: any nonzero byte is true
  else return static_cast<uint64_t>(static_cast<int64_t>(v));
}

// valid:  h = mix64(h ^ mix64(v + seed))
// NULL :  h = mix64(rotl(h, 29) + null_seed)
// Both branches are computed and blended so the loop stays branch-free.
template <typename T>
[[gnu::always_inline]] inline void fold_fixed(uint64_t* __restrict h, const T* __restrict v, const uint8_t* __restrict valid,
                size_t n, uint64_t seed, uint64_t nseed) {
  if (!valid) {
    for (size_t i = 0; i < n; ++i) {
      uint64_t x = load_fixed(v[i]);
      h[i] = mix64(h[i] ^ mix64(x + seed));
    }
  } else {
    for (size_t i = 0; i < n; ++i) {
      uint64_t x = load_fixed(v[i]);
      uint64_t a = mix64(h[i] ^ mix64(x + seed));
      uint64_t b = mix64(rotl64(h[i], 29) + nseed);
      h[i] = valid[i] ? a : b;
    }
  }
}

[[gnu::always_inline]] inline void fold_double(uint64_t* __restrict h, const double* __restrict v, const uint8_t* __restrict valid,
                 size_t n, uint64_t seed, uint64_t nseed, bool normalize) {
  if (!valid) {
    for (size_t i = 0; i < n; ++i) {
      uint64_t x = canonical_double_bits(v[i], normalize);
      h[i] = mix64(h[i] ^ mix64(x + seed));
    }
  } else {
    for (size_t i = 0; i < n; ++i) {
      uint64_t x = canonical_double_bits(v[i], normalize);
      uint64_t a = mix64(h[i] ^ mix64(x + seed));
      uint64_t b = mix64(rotl64(h[i], 29) + nseed);
      h[i] = valid[i] ? a : b;
    }
  }
}

void fold_string(uint64_t* h, const int64_t* off, const char* data, const uint8_t* valid, size_t n,
                 uint64_t seed, uint64_t nseed) {
  for (size_t i = 0; i < n; ++i) {
    if (valid && !valid[i]) {
      h[i] = mix64(rotl64(h[i], 29) + nseed);
    } else {
      uint64_t c = hash_bytes(data + off[i], static_cast<size_t>(off[i + 1] - off[i]), seed);
      h[i] = mix64(h[i] ^ c);
    }
  }
}

}  // namespace

NKDIFF_HASH_CLONES
void hash_rows(const Schema& schema, const Batch& batch, const HashOptions& opt, uint64_t* out) {
  const size_t n = batch.num_rows;
  if (batch.columns.size() != schema.num_columns()) throw std::invalid_argument("batch/schema column count mismatch");
  for (size_t i = 0; i < n; ++i) out[i] = opt.seed;

  for (size_t c = 0; c < schema.num_columns(); ++c) {
    const Column& col = batch.columns[c];
    const Type t = schema.types[c];
    if (col.type != t) throw std::invalid_argument("batch column type differs from schema");
    const uint64_t seed = column_seed(opt, c, t);
    const uint64_t nseed = column_null_seed(opt, c, t);
    switch (t) {
      case Type::Int64:
        fold_fixed(out, static_cast<const int64_t*>(col.values), col.validity, n, seed, nseed);
        break;
      case Type::Int32:
        fold_fixed(out, static_cast<const int32_t*>(col.values), col.validity, n, seed, nseed);
        break;
      case Type::Bool:
        fold_fixed(out, static_cast<const uint8_t*>(col.values), col.validity, n, seed, nseed);
        break;
      case Type::Float64:
        fold_double(out, static_cast<const double*>(col.values), col.validity, n, seed, nseed, opt.normalize_float);
        break;
      case Type::String:
        fold_string(out, col.offsets, col.data, col.validity, n, seed, nseed);
        break;
    }
  }
  const uint64_t fin = mix64(opt.seed ^ schema.num_columns());
  const uint64_t mask = opt.debug_hash_mask;
  for (size_t i = 0; i < n; ++i) out[i] = mix64(out[i] ^ fin) & mask;
}

}  // namespace nkdiff
