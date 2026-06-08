#include "carde/simd.h"

#include <immintrin.h>

#include <algorithm>
#include <limits>

namespace carde::simd {

bool hasAvx2() {
  static const bool ok = __builtin_cpu_supports("avx2");
  return ok;
}

double reduceScalar(const double* x, size_t n, Op op) {
  if (n == 0) return 0.0;
  switch (op) {
    case Op::Sum: {
      double s = 0.0;
      for (size_t i = 0; i < n; ++i) s += x[i];
      return s;
    }
    case Op::Min: {
      double m = x[0];
      for (size_t i = 1; i < n; ++i) m = std::min(m, x[i]);
      return m;
    }
    case Op::Max: {
      double m = x[0];
      for (size_t i = 1; i < n; ++i) m = std::max(m, x[i]);
      return m;
    }
  }
  return 0.0;
}

// Compiled for AVX2+FMA regardless of global flags; only called when the CPU
// supports AVX2 (see reduce()).
__attribute__((target("avx2,fma"))) double reduceAvx2(const double* x, size_t n, Op op) {
  if (n == 0) return 0.0;
  const size_t lanes = 4;       // doubles per __m256d
  const size_t unroll = 4;      // 4 independent accumulators to hide latency
  const size_t step = lanes * unroll;  // 16 doubles/iter

  if (op == Op::Sum) {
    __m256d a0 = _mm256_setzero_pd(), a1 = _mm256_setzero_pd();
    __m256d a2 = _mm256_setzero_pd(), a3 = _mm256_setzero_pd();
    size_t i = 0;
    for (; i + step <= n; i += step) {
      a0 = _mm256_add_pd(a0, _mm256_loadu_pd(x + i + 0 * lanes));
      a1 = _mm256_add_pd(a1, _mm256_loadu_pd(x + i + 1 * lanes));
      a2 = _mm256_add_pd(a2, _mm256_loadu_pd(x + i + 2 * lanes));
      a3 = _mm256_add_pd(a3, _mm256_loadu_pd(x + i + 3 * lanes));
    }
    __m256d acc = _mm256_add_pd(_mm256_add_pd(a0, a1), _mm256_add_pd(a2, a3));
    // horizontal sum of the 4 lanes
    __m128d lo = _mm256_castpd256_pd128(acc);
    __m128d hi = _mm256_extractf128_pd(acc, 1);
    __m128d s = _mm_add_pd(lo, hi);
    s = _mm_add_sd(s, _mm_unpackhi_pd(s, s));
    double total = _mm_cvtsd_f64(s);
    for (; i < n; ++i) total += x[i];  // scalar tail
    return total;
  }

  // Min / Max
  const bool isMin = (op == Op::Min);
  __m256d v0 = _mm256_set1_pd(x[0]), v1 = v0, v2 = v0, v3 = v0;
  size_t i = 0;
  for (; i + step <= n; i += step) {
    __m256d l0 = _mm256_loadu_pd(x + i + 0 * lanes);
    __m256d l1 = _mm256_loadu_pd(x + i + 1 * lanes);
    __m256d l2 = _mm256_loadu_pd(x + i + 2 * lanes);
    __m256d l3 = _mm256_loadu_pd(x + i + 3 * lanes);
    if (isMin) {
      v0 = _mm256_min_pd(v0, l0); v1 = _mm256_min_pd(v1, l1);
      v2 = _mm256_min_pd(v2, l2); v3 = _mm256_min_pd(v3, l3);
    } else {
      v0 = _mm256_max_pd(v0, l0); v1 = _mm256_max_pd(v1, l1);
      v2 = _mm256_max_pd(v2, l2); v3 = _mm256_max_pd(v3, l3);
    }
  }
  __m256d acc = isMin ? _mm256_min_pd(_mm256_min_pd(v0, v1), _mm256_min_pd(v2, v3))
                      : _mm256_max_pd(_mm256_max_pd(v0, v1), _mm256_max_pd(v2, v3));
  __m128d lo = _mm256_castpd256_pd128(acc);
  __m128d hi = _mm256_extractf128_pd(acc, 1);
  __m128d r = isMin ? _mm_min_pd(lo, hi) : _mm_max_pd(lo, hi);
  __m128d r2 = _mm_unpackhi_pd(r, r);
  r = isMin ? _mm_min_sd(r, r2) : _mm_max_sd(r, r2);
  double res = _mm_cvtsd_f64(r);
  for (; i < n; ++i) res = isMin ? std::min(res, x[i]) : std::max(res, x[i]);
  return res;
}

double reduce(const double* x, size_t n, Op op) {
  if (hasAvx2()) return reduceAvx2(x, n, op);
  return reduceScalar(x, n, op);
}

}  // namespace carde::simd
