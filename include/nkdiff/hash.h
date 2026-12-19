// Stage 1: whole-row fingerprinting.
//
// Each row gets a 64-bit hash computed column-at-a-time over a batch, with no
// string concatenation. Fixed-width columns are tight branch-free loops that
// the compiler vectorizes (AVX2 / AVX-512: 64-bit multiplies become vpmullq).
//
// Encoding rules (so different rows do not hash alike by construction):
//  * Every column has its own seed derived from (global seed, column index, type),
//    so (a, b) and (b, a) hash differently.
//  * NULL is folded into the running row hash with a different operation than any
//    value (rotate + add with a NULL seed instead of xor + mix of the value). So no
//    fixed value collides with NULL; NULL, 0, '' and the string 'NULL' all differ.
//  * Strings hash their length into the initial state, so '' differs from NULL and
//    'ab' differs from 'ab\0'.
//  * Floats (option, default on): -0.0 is treated as 0.0 and every NaN as one NaN,
//    matching SQL "IS NOT DISTINCT FROM" style equality. The row encoding used for
//    exact comparison applies the same normalization.
#pragma once

#include <cstdint>
#include <cstring>

#include "nkdiff/types.h"

namespace nkdiff {

struct HashOptions {
  uint64_t seed = 0x6e6b646966660001ULL;
  bool normalize_float = true;
  // Test hook only: AND-mask applied to the final hash to force collisions.
  uint64_t debug_hash_mask = ~0ULL;
};

// Bijective 64-bit finalizer (two multiplies, three xor-shifts).
inline uint64_t mix64(uint64_t x) {
  x ^= x >> 32;
  x *= 0xd6e8feb86659fd93ULL;
  x ^= x >> 32;
  x *= 0xd6e8feb86659fd93ULL;
  x ^= x >> 32;
  return x;
}

inline uint64_t rotl64(uint64_t x, int r) { return (x << r) | (x >> (64 - r)); }

// Hash of a byte string; length is part of the state.
uint64_t hash_bytes(const char* p, size_t n, uint64_t seed);

// Per-column seeds, derived once per schema.
uint64_t column_seed(const HashOptions& opt, size_t col, Type t);
uint64_t column_null_seed(const HashOptions& opt, size_t col, Type t);

// Canonical bit pattern of a double under the options (normalization of -0.0 / NaN).
inline uint64_t canonical_double_bits(double x, bool normalize) {
  if (normalize) {
    if (x == 0.0) x = 0.0;
  }
  uint64_t bits;
  std::memcpy(&bits, &x, 8);
  if (normalize && x != x) bits = 0x7ff8000000000000ULL;
  return bits;
}

// Computes the row hash of every row of `batch` into out[0 .. batch.num_rows).
void hash_rows(const Schema& schema, const Batch& batch, const HashOptions& opt, uint64_t* out);

}  // namespace nkdiff
