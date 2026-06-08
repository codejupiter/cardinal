#include <cstdint>
#include <limits>
#include <random>
#include <vector>

#include "carde/compression.h"
#include "testing.h"

using carde::Sample;
using carde::compress;
using carde::decompress;

TEST(Compression, EmptyRoundTrip) {
  auto bytes = compress({});
  auto back = decompress(bytes);
  EXPECT_TRUE(back.empty());
}

TEST(Compression, SingleSample) {
  std::vector<Sample> in = {{1700000000000, 42.5}};
  auto back = decompress(compress(in));
  EXPECT_EQ(back.size(), size_t(1));
  EXPECT_TRUE(back == in);
}

TEST(Compression, RegularIntervalGauge) {
  std::vector<Sample> in;
  int64_t ts = 1700000000000;
  for (int i = 0; i < 1000; ++i) { in.push_back({ts, 100.0 + (i % 7)}); ts += 15000; }
  auto bytes = compress(in);
  EXPECT_TRUE(decompress(bytes) == in);
  // Regular timestamps + small value variation should compress hard.
  double bytes_per_sample = double(bytes.size()) / in.size();
  std::printf("  compression: %.2f bytes/sample\n", bytes_per_sample);
  EXPECT_TRUE(bytes_per_sample < 4.0);
}

TEST(Compression, MonotonicCounter) {
  std::vector<Sample> in;
  int64_t ts = 1700000000000;
  double v = 0;
  for (int i = 0; i < 500; ++i) { in.push_back({ts, v}); ts += 10000; v += 3; }
  EXPECT_TRUE(decompress(compress(in)) == in);
}

TEST(Compression, IrregularAndNegatives) {
  std::vector<Sample> in = {
      {0, 0.0}, {5, -1.5}, {6, -1.5}, {100, 1e9}, {101, -1e-9},
      {99999999, 3.14159}, {100000000, 3.14159}, {100000050, 2.71828}};
  EXPECT_TRUE(decompress(compress(in)) == in);
}

TEST(Compression, SpecialFloats) {
  std::vector<Sample> in = {
      {1, 0.0}, {2, -0.0}, {3, 1.0 / 3.0},
      {4, std::numeric_limits<double>::max()},
      {5, std::numeric_limits<double>::min()}};
  auto back = decompress(compress(in));
  EXPECT_EQ(back.size(), in.size());
  for (size_t i = 0; i < in.size(); ++i) EXPECT_TRUE(back[i] == in[i]);
}

// Property test: decompress(compress(x)) == x for many randomized inputs.
TEST(Compression, RandomizedRoundTripProperty) {
  std::mt19937_64 rng(0xC0FFEE);
  std::uniform_int_distribution<int> ndist(1, 400);
  std::uniform_int_distribution<int64_t> stepdist(0, 60000);
  std::uniform_real_distribution<double> vdist(-1e6, 1e6);
  for (int iter = 0; iter < 500; ++iter) {
    int n = ndist(rng);
    std::vector<Sample> in;
    int64_t ts = std::uniform_int_distribution<int64_t>(0, 1'700'000'000'000)(rng);
    for (int i = 0; i < n; ++i) { ts += stepdist(rng); in.push_back({ts, vdist(rng)}); }
    auto back = decompress(compress(in));
    EXPECT_EQ(back.size(), in.size());
    if (back.size() == in.size())
      for (size_t i = 0; i < in.size(); ++i) EXPECT_TRUE(back[i] == in[i]);
  }
}

// Fuzz-style: the decoder must never crash on arbitrary bytes (error is fine).
TEST(Compression, DecoderToleratesGarbage) {
  std::mt19937_64 rng(7);
  for (int iter = 0; iter < 2000; ++iter) {
    int n = std::uniform_int_distribution<int>(0, 64)(rng);
    std::vector<uint8_t> junk(n);
    for (auto& b : junk) b = static_cast<uint8_t>(rng());
    try { (void)decompress(junk); } catch (...) { /* expected on truncation */ }
  }
  EXPECT_TRUE(true);  // reaching here without a crash is the assertion
}

TEST_MAIN()
