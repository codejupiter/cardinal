#include <cmath>
#include <random>
#include <vector>

#include "carde/simd.h"
#include "testing.h"

using namespace carde::simd;

TEST(Simd, MatchesScalarRandomized) {
  std::mt19937_64 rng(123);
  std::uniform_real_distribution<double> vd(-1e6, 1e6);
  // Lengths around the 16-wide unroll boundary to exercise the scalar tail.
  for (int n : {0, 1, 3, 4, 7, 15, 16, 17, 31, 64, 1000, 99991}) {
    std::vector<double> x(n);
    for (auto& v : x) v = vd(rng);

    // Min/Max are exact between paths.
    if (n > 0) {
      EXPECT_NEAR(reduceAvx2(x.data(), n, Op::Min), reduceScalar(x.data(), n, Op::Min), 0.0);
      EXPECT_NEAR(reduceAvx2(x.data(), n, Op::Max), reduceScalar(x.data(), n, Op::Max), 0.0);
    }
    // Sum differs only in float rounding order -> relative tolerance.
    double a = reduceAvx2(x.data(), n, Op::Sum);
    double b = reduceScalar(x.data(), n, Op::Sum);
    double tol = 1e-6 * (std::fabs(b) + 1.0);
    EXPECT_NEAR(a, b, tol);
  }
}

TEST(Simd, KnownValues) {
  std::vector<double> x = {3, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5};
  EXPECT_NEAR(reduce(x.data(), x.size(), Op::Sum), 44.0, 1e-9);
  EXPECT_NEAR(reduce(x.data(), x.size(), Op::Min), 1.0, 1e-9);
  EXPECT_NEAR(reduce(x.data(), x.size(), Op::Max), 9.0, 1e-9);
}

TEST(Simd, EmptyIsZero) {
  EXPECT_NEAR(reduce(nullptr, 0, Op::Sum), 0.0, 0.0);
}

TEST_MAIN()
