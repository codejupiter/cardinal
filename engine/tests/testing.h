#pragma once
//
// testing.h — a tiny, dependency-free test harness.
//
// Intentionally zero third-party deps so the engine builds and tests run
// anywhere with just a compiler. The macro surface mirrors GoogleTest, so
// swapping in GTest later (for richer output/CI integration) is mechanical.
//
#include <cmath>
#include <cstdio>
#include <functional>
#include <string>
#include <vector>

namespace t {
struct Case { std::string name; std::function<void()> fn; };
inline std::vector<Case>& registry() { static std::vector<Case> r; return r; }
inline int& failures() { static int f = 0; return f; }
struct Reg { Reg(const std::string& n, std::function<void()> fn) { registry().push_back({n, fn}); } };
}  // namespace t

#define TEST(suite, name)                                                    \
  static void suite##_##name();                                              \
  static ::t::Reg reg_##suite##_##name(#suite "." #name, suite##_##name);    \
  static void suite##_##name()

#define EXPECT_TRUE(cond)                                                    \
  do { if (!(cond)) { ::t::failures()++;                                     \
    std::printf("  FAIL %s:%d EXPECT_TRUE(%s)\n", __FILE__, __LINE__, #cond);\
  } } while (0)

#define EXPECT_EQ(a, b)                                                      \
  do { auto _a = (a); auto _b = (b); if (!(_a == _b)) { ::t::failures()++;   \
    std::printf("  FAIL %s:%d EXPECT_EQ(%s, %s)\n", __FILE__, __LINE__, #a, #b);\
  } } while (0)

#define EXPECT_NEAR(a, b, eps)                                               \
  do { double _a = (a); double _b = (b); if (std::fabs(_a - _b) > (eps)) {   \
    ::t::failures()++;                                                       \
    std::printf("  FAIL %s:%d EXPECT_NEAR(%s,%s) got %g vs %g\n",            \
                __FILE__, __LINE__, #a, #b, _a, _b);                         \
  } } while (0)

inline int runAllTests() {
  std::printf("running %zu test(s)\n", ::t::registry().size());
  for (auto& c : ::t::registry()) {
    int before = ::t::failures();
    c.fn();
    std::printf("[%s] %s\n", ::t::failures() == before ? "PASS" : "FAIL", c.name.c_str());
  }
  if (::t::failures() == 0) { std::printf("ALL TESTS PASSED\n"); return 0; }
  std::printf("%d CHECK(S) FAILED\n", ::t::failures());
  return 1;
}

#define TEST_MAIN() int main() { return runAllTests(); }
