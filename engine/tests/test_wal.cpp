#include <fcntl.h>
#include <unistd.h>

#include <cstdio>
#include <string>
#include <vector>

#include "carde/wal.h"
#include "testing.h"

using namespace carde;

static std::string tmpPath(const char* tag) {
  return std::string("/tmp/carde_test_") + tag + "_" + std::to_string(::getpid()) + ".wal";
}

TEST(Wal, AppendThenReplay) {
  auto path = tmpPath("basic");
  ::unlink(path.c_str());
  {
    Wal w(path);
    for (int i = 0; i < 100; ++i) w.append({uint64_t(i % 4), 1000 + i, double(i) * 1.5});
  }
  std::vector<WalRecord> got;
  size_t n = Wal::replay(path, [&](const WalRecord& r) { got.push_back(r); });
  EXPECT_EQ(n, size_t(100));
  EXPECT_EQ(got.size(), size_t(100));
  EXPECT_EQ(got[50].ts_ms, int64_t(1050));
  EXPECT_NEAR(got[50].value, 75.0, 1e-9);
  ::unlink(path.c_str());
}

TEST(Wal, TruncatedTailStopsCleanly) {
  auto path = tmpPath("torn");
  ::unlink(path.c_str());
  {
    Wal w(path);
    for (int i = 0; i < 10; ++i) w.append({1, 1000 + i, double(i)});
  }
  // Simulate a torn write: chop the last few bytes off the file.
  int fd = ::open(path.c_str(), O_RDWR);
  off_t sz = ::lseek(fd, 0, SEEK_END);
  ::ftruncate(fd, sz - 5);
  ::close(fd);

  size_t n = Wal::replay(path, [](const WalRecord&) {});
  EXPECT_EQ(n, size_t(9));  // last record discarded, first 9 intact
  ::unlink(path.c_str());
}

TEST(Wal, BitFlipDetectedByCrc) {
  auto path = tmpPath("crc");
  ::unlink(path.c_str());
  {
    Wal w(path);
    for (int i = 0; i < 5; ++i) w.append({1, 1000 + i, double(i)});
  }
  // Flip a byte inside the 3rd record's payload (header is 8 bytes/rec=24).
  int fd = ::open(path.c_str(), O_RDWR);
  off_t recsz = 8 + 24;
  ::lseek(fd, recsz * 2 + 10, SEEK_SET);
  uint8_t b; ::read(fd, &b, 1); b ^= 0xFF;
  ::lseek(fd, recsz * 2 + 10, SEEK_SET); ::write(fd, &b, 1);
  ::close(fd);

  size_t n = Wal::replay(path, [](const WalRecord&) {});
  EXPECT_EQ(n, size_t(2));  // stops at the corrupted 3rd record
  ::unlink(path.c_str());
}

TEST(Wal, TruncateClearsLog) {
  auto path = tmpPath("trunc");
  ::unlink(path.c_str());
  Wal w(path);
  for (int i = 0; i < 10; ++i) w.append({1, 1000 + i, double(i)});
  w.truncate();
  w.append({1, 9999, 1.0});
  size_t n = Wal::replay(path, [](const WalRecord&) {});
  EXPECT_EQ(n, size_t(1));
  ::unlink(path.c_str());
}

TEST_MAIN()
