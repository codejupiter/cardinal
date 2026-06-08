#pragma once
//
// simd.h — vectorized reductions over contiguous f64 arrays for the query
// aggregation hot path (sum / min / max). An AVX2 implementation is selected at
// runtime via CPU feature detection, with a scalar fallback so the same binary
// runs on machines without AVX2.
//
// Note on floating point: SIMD sum uses multiple lane accumulators, so its
// rounding order differs from a strict left-to-right scalar sum. Both are
// equally valid; results agree to a small tolerance, not bit-for-bit. Min/max
// are exact.
//
#include <cstddef>

namespace carde::simd {

enum class Op { Sum, Min, Max };

bool hasAvx2();

// Reduce x[0..n) under `op`. For n == 0: Sum -> 0; Min/Max -> 0.
double reduce(const double* x, size_t n, Op op);

// Exposed for benchmarking/testing the two paths directly.
double reduceScalar(const double* x, size_t n, Op op);
double reduceAvx2(const double* x, size_t n, Op op);

}  // namespace carde::simd
