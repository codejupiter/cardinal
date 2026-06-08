// bench_compression.cpp — microbenchmarks for the hot path.
//
// Dependency-free wall-clock benchmarks (swap in Google Benchmark in CI for
// statistical rigor). Reports compression ratio, encode/decode throughput,
// and end-to-end engine ingest throughput.
//
#include <chrono>
#include <cstdio>
#include <random>
#include <vector>

#include "carde/compression.h"
#include "carde/engine.h"
#include "carde/simd.h"

using namespace carde;
using Clock = std::chrono::steady_clock;

static double seconds(Clock::time_point a, Clock::time_point b) {
  return std::chrono::duration<double>(b - a).count();
}

int main() {
  const int N = 200000;

  // Realistic-ish series: 15s scrape interval, slowly drifting gauge.
  std::vector<Sample> data;
  data.reserve(N);
  std::mt19937_64 rng(1);
  std::normal_distribution<double> noise(0, 0.5);
  int64_t ts = 1700000000000;
  double v = 500;
  for (int i = 0; i < N; ++i) { v += noise(rng); data.push_back({ts, v}); ts += 15000; }

  // --- Compression ratio + encode throughput ---
  auto t0 = Clock::now();
  auto bytes = compress(data);
  auto t1 = Clock::now();
  double bps = double(bytes.size()) / N;
  double enc_mps = N / seconds(t0, t1) / 1e6;
  std::printf("compress:   %.3f bytes/sample, %.1f M samples/s\n", bps, enc_mps);

  // --- Decode throughput ---
  auto t2 = Clock::now();
  auto back = decompress(bytes);
  auto t3 = Clock::now();
  double dec_mps = N / seconds(t2, t3) / 1e6;
  std::printf("decompress: %.1f M samples/s (roundtrip ok=%d)\n",
              dec_mps, back == data ? 1 : 0);

  // --- End-to-end engine ingest (WAL disabled to isolate CPU cost) ---
  Engine eng("", 512);
  auto t4 = Clock::now();
  for (auto& s : data) eng.append(1, s.ts_ms, s.value);
  auto t5 = Clock::now();
  std::printf("engine ingest (no WAL): %.2f M samples/s\n",
              N / seconds(t4, t5) / 1e6);

  // --- Query throughput: full-range sum ---
  auto t6 = Clock::now();
  volatile double sink = 0;
  for (int i = 0; i < 100; ++i)
    sink += *eng.query(1, 0, ts, Agg::Sum).scalar;
  auto t7 = Clock::now();
  std::printf("query (full-range sum): %.2f ms/query over %d samples\n",
              seconds(t6, t7) / 100 * 1000, N);
  (void)sink;

  // --- SIMD vs scalar reduction ---
  // Two regimes: a cache-resident buffer (compute-bound, like aggregating a
  // decompressed chunk — the representative case) and a huge buffer
  // (memory-bandwidth-bound, where SIMD can't help much).
  std::printf("\nSIMD reduction (avx2=%s):\n", carde::simd::hasAvx2() ? "yes" : "no");
  auto benchReduce = [&](const char* label, size_t sz, int reps) {
    std::vector<double> buf(sz);
    for (size_t i = 0; i < sz; ++i) buf[i] = data[i % N].value;
    for (auto op : {carde::simd::Op::Sum, carde::simd::Op::Max}) {
      const char* name = op == carde::simd::Op::Sum ? "sum" : "max";
      volatile double sink2 = 0;
      auto s0 = Clock::now();
      for (int r = 0; r < reps; ++r) sink2 += carde::simd::reduceScalar(buf.data(), sz, op);
      auto s1 = Clock::now();
      for (int r = 0; r < reps; ++r) sink2 += carde::simd::reduceAvx2(buf.data(), sz, op);
      auto s2 = Clock::now();
      double sc = seconds(s0, s1), av = seconds(s1, s2);
      double elems = double(sz) * reps;
      std::printf("  %-9s %-3s  scalar %7.1f Melem/s   avx2 %7.1f Melem/s   speedup %.2fx\n",
                  label, name, elems / sc / 1e6, elems / av / 1e6, sc / av);
      (void)sink2;
    }
  };
  benchReduce("L2-cache", 8192, 20000);       // 64 KiB, compute-bound
  benchReduce("RAM", 50'000'000, 1);          // 400 MiB, bandwidth-bound
  return 0;
}
