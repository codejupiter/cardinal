#include <unistd.h>

#include <atomic>
#include <string>
#include <thread>
#include <vector>

#include "carde/shmring.h"
#include "testing.h"

using namespace carde::shm;

static std::string tmpPath(const char* tag) {
  return std::string("/tmp/carde_shm_") + tag + "_" + std::to_string(::getpid());
}

TEST(ShmRing, RoundTripInOrder) {
  auto path = tmpPath("rt");
  ::unlink(path.c_str());
  ShmRing* w = ShmRing::create(path, 16);
  EXPECT_TRUE(w != nullptr);
  for (int i = 0; i < 10; ++i) EXPECT_TRUE(w->tryPush({uint64_t(i), 1000 + i, double(i) * 2}));

  ShmRing* r = ShmRing::open(path);
  EXPECT_TRUE(r != nullptr);
  std::vector<Record> got;
  size_t n = r->poll([&](const Record& rec) { got.push_back(rec); }, 100);
  EXPECT_EQ(n, size_t(10));
  EXPECT_EQ(got.size(), size_t(10));
  for (int i = 0; i < 10; ++i) {
    EXPECT_EQ(got[i].series_id, uint64_t(i));
    EXPECT_EQ(got[i].ts_ms, int64_t(1000 + i));
    EXPECT_NEAR(got[i].value, double(i) * 2, 1e-9);
  }
  delete w;
  delete r;
  ::unlink(path.c_str());
}

TEST(ShmRing, FullReturnsFalseAndDropPolicyCounts) {
  auto path = tmpPath("full");
  ::unlink(path.c_str());
  ShmRing* w = ShmRing::create(path, 4);  // capacity 4
  int ok = 0, full = 0;
  for (int i = 0; i < 6; ++i) {
    if (w->tryPush({1, i, double(i)})) ok++;
    else { full++; w->recordDrop(); }  // this producer's policy: drop on full
  }
  EXPECT_EQ(ok, 4);
  EXPECT_EQ(full, 2);
  EXPECT_EQ(w->dropped(), uint64_t(2));
  delete w;
  ::unlink(path.c_str());
}

TEST(ShmRing, WrapAround) {
  auto path = tmpPath("wrap");
  ::unlink(path.c_str());
  ShmRing* ring = ShmRing::create(path, 4);
  // Push/drain repeatedly so indices wrap past capacity many times.
  int64_t expectTs = 0;
  int next = 0;
  for (int round = 0; round < 100; ++round) {
    for (int i = 0; i < 3; ++i) EXPECT_TRUE(ring->tryPush({1, next++, 0}));
    int drained = ring->poll([&](const Record& r) { EXPECT_EQ(r.ts_ms, expectTs++); }, 100);
    EXPECT_EQ(drained, 3);
  }
  delete ring;
  ::unlink(path.c_str());
}

// Threaded single-producer/single-consumer stress — run under TSan in CI to
// validate the release/acquire pairing.
TEST(ShmRing, ThreadedSpscStress) {
  auto path = tmpPath("spsc");
  ::unlink(path.c_str());
  ShmRing* ring = ShmRing::create(path, 1024);
  const int N = 200000;

  std::thread producer([&] {
    for (int i = 0; i < N; ++i) {
      while (!ring->tryPush({uint64_t(i % 8), int64_t(i), double(i)})) {
        std::this_thread::yield();  // ring full, let consumer catch up
      }
    }
  });

  std::atomic<int64_t> sum{0};
  int received = 0;
  std::thread consumer([&] {
    while (received < N) {
      received += static_cast<int>(ring->poll(
          [&](const Record& r) { sum.fetch_add(int64_t(r.value), std::memory_order_relaxed); }, 256));
    }
  });

  producer.join();
  consumer.join();
  EXPECT_EQ(received, N);
  // sum of 0..N-1
  int64_t expect = int64_t(N) * (N - 1) / 2;
  EXPECT_EQ(sum.load(), expect);
  EXPECT_EQ(ring->dropped(), uint64_t(0));  // producer retried, never dropped
  delete ring;
  ::unlink(path.c_str());
}

TEST_MAIN()
