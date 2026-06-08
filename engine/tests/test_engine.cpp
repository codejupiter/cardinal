#include <unistd.h>

#include <atomic>
#include <string>
#include <thread>
#include <vector>

#include "carde/engine.h"
#include "testing.h"

using namespace carde;

static std::string tmpWal(const char* tag) {
  return std::string("/tmp/carde_eng_") + tag + "_" + std::to_string(::getpid()) + ".wal";
}

TEST(Engine, RawQueryAcrossChunkBoundary) {
  Engine e("", /*chunk_samples=*/16);  // small chunks to force sealing
  for (int i = 0; i < 100; ++i) e.append(1, 1000 + i * 10, double(i));
  auto r = e.query(1, 1000, 1000 + 99 * 10, Agg::Raw);
  EXPECT_EQ(r.points.size(), size_t(100));
  EXPECT_EQ(r.points.front().ts_ms, int64_t(1000));
  EXPECT_NEAR(r.points.back().value, 99.0, 1e-9);
  auto st = e.stats();
  EXPECT_TRUE(st.chunks > 0);  // proves sealing/compression on the read path
}

TEST(Engine, RangePruning) {
  Engine e("", 16);
  for (int i = 0; i < 100; ++i) e.append(1, 1000 + i * 10, double(i));
  auto r = e.query(1, 1300, 1500, Agg::Raw);  // ts 1300..1500 -> indices 30..50
  EXPECT_EQ(r.points.size(), size_t(21));
  EXPECT_EQ(r.points.front().ts_ms, int64_t(1300));
  EXPECT_EQ(r.points.back().ts_ms, int64_t(1500));
}

TEST(Engine, Aggregations) {
  Engine e("", 8);
  // values 1..10 at 1s spacing
  for (int i = 1; i <= 10; ++i) e.append(7, int64_t(i) * 1000, double(i));
  EXPECT_NEAR(*e.query(7, 0, 100000, Agg::Sum).scalar, 55.0, 1e-9);
  EXPECT_NEAR(*e.query(7, 0, 100000, Agg::Min).scalar, 1.0, 1e-9);
  EXPECT_NEAR(*e.query(7, 0, 100000, Agg::Max).scalar, 10.0, 1e-9);
  EXPECT_NEAR(*e.query(7, 0, 100000, Agg::Avg).scalar, 5.5, 1e-9);
  EXPECT_NEAR(*e.query(7, 0, 100000, Agg::Count).scalar, 10.0, 1e-9);
  // rate: (10-1)/((10000-1000)/1000) = 9/9 = 1.0 per second
  EXPECT_NEAR(*e.query(7, 0, 100000, Agg::Rate).scalar, 1.0, 1e-9);
}

TEST(Engine, MissingSeries) {
  Engine e("", 8);
  EXPECT_EQ(e.query(999, 0, 100, Agg::Raw).points.size(), size_t(0));
  EXPECT_NEAR(*e.query(999, 0, 100, Agg::Sum).scalar, 0.0, 1e-9);
}

TEST(Engine, CrashRecoveryFromWal) {
  auto path = tmpWal("recover");
  ::unlink(path.c_str());
  {
    Engine e(path, 16);
    for (int i = 0; i < 50; ++i) e.append(3, 1000 + i, double(i));
    // simulate crash: drop the Engine without flushing chunks to disk
  }
  Engine e2(path, 16);
  size_t recovered = e2.recover();
  EXPECT_EQ(recovered, size_t(50));
  auto r = e2.query(3, 1000, 1049, Agg::Raw);
  EXPECT_EQ(r.points.size(), size_t(50));
  EXPECT_NEAR(r.points.back().value, 49.0, 1e-9);
  ::unlink(path.c_str());
}

TEST(Engine, ConcurrentAppendAndQuery) {
  // Exercises the engine's internal locking: many threads append to distinct
  // and shared series while others query concurrently. Run under TSan in CI,
  // this asserts the shared-state path is race-free.
  Engine e("", 32);
  std::atomic<bool> stop{false};
  std::vector<std::thread> writers;
  for (int w = 0; w < 4; ++w) {
    writers.emplace_back([&, w] {
      for (int i = 0; i < 2000; ++i)
        e.append(uint64_t(w % 2), int64_t(w) * 100000 + i, double(i));
    });
  }
  std::vector<std::thread> readers;
  for (int r = 0; r < 2; ++r) {
    readers.emplace_back([&] {
      while (!stop.load()) {
        (void)e.query(0, 0, 1'000'000, Agg::Count);
        (void)e.query(1, 0, 1'000'000, Agg::Sum);
      }
    });
  }
  for (auto& t : writers) t.join();
  stop.store(true);
  for (auto& t : readers) t.join();
  auto st = e.stats();
  EXPECT_EQ(st.samples, uint64_t(4 * 2000));
}

TEST_MAIN()
