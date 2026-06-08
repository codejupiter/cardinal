#include "carde/wal.h"

#include <fcntl.h>
#include <unistd.h>

#include <array>
#include <cstring>
#include <stdexcept>
#include <vector>

namespace carde {

// Standard CRC-32 (IEEE 802.3), table-driven. Built once on first use.
uint32_t crc32(const uint8_t* data, size_t len) {
  static std::array<uint32_t, 256> table = [] {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int k = 0; k < 8; ++k) c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
      t[i] = c;
    }
    return t;
  }();
  uint32_t c = 0xFFFFFFFFu;
  for (size_t i = 0; i < len; ++i) c = table[(c ^ data[i]) & 0xFF] ^ (c >> 8);
  return c ^ 0xFFFFFFFFu;
}

namespace {
constexpr size_t kPayloadLen = sizeof(uint64_t) + sizeof(int64_t) + sizeof(double);

void encodePayload(const WalRecord& r, uint8_t* out) {
  std::memcpy(out + 0, &r.series_id, 8);
  std::memcpy(out + 8, &r.ts_ms, 8);
  std::memcpy(out + 16, &r.value, 8);
}
void decodePayload(const uint8_t* in, WalRecord* r) {
  std::memcpy(&r->series_id, in + 0, 8);
  std::memcpy(&r->ts_ms, in + 8, 8);
  std::memcpy(&r->value, in + 16, 8);
}

bool readExactly(int fd, uint8_t* buf, size_t n) {
  size_t got = 0;
  while (got < n) {
    ssize_t r = ::read(fd, buf + got, n - got);
    if (r <= 0) return false;
    got += static_cast<size_t>(r);
  }
  return true;
}
}  // namespace

Wal::Wal(std::string path, bool sync_on_write) : path_(std::move(path)), sync_(sync_on_write) {
  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd_ < 0) throw std::runtime_error("wal: open failed: " + path_);
}

Wal::~Wal() {
  if (fd_ >= 0) ::close(fd_);
}

void Wal::append(const WalRecord& rec) {
  uint8_t payload[kPayloadLen];
  encodePayload(rec, payload);
  uint32_t len = static_cast<uint32_t>(kPayloadLen);
  uint32_t crc = crc32(payload, kPayloadLen);

  std::vector<uint8_t> frame(8 + kPayloadLen);
  std::memcpy(frame.data() + 0, &len, 4);
  std::memcpy(frame.data() + 4, &crc, 4);
  std::memcpy(frame.data() + 8, payload, kPayloadLen);

  size_t off = 0;
  while (off < frame.size()) {
    ssize_t w = ::write(fd_, frame.data() + off, frame.size() - off);
    if (w < 0) throw std::runtime_error("wal: write failed");
    off += static_cast<size_t>(w);
  }
  if (sync_) ::fsync(fd_);
}

size_t Wal::replay(const std::string& path, const std::function<void(const WalRecord&)>& fn) {
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) return 0;  // no log yet
  size_t count = 0;
  for (;;) {
    uint8_t hdr[8];
    if (!readExactly(fd, hdr, 8)) break;  // clean EOF or torn header
    uint32_t len, crc;
    std::memcpy(&len, hdr + 0, 4);
    std::memcpy(&crc, hdr + 4, 4);
    if (len != kPayloadLen) break;  // garbage length -> stop at corruption
    uint8_t payload[kPayloadLen];
    if (!readExactly(fd, payload, kPayloadLen)) break;  // torn tail
    if (crc32(payload, kPayloadLen) != crc) break;       // corrupt record
    WalRecord r;
    decodePayload(payload, &r);
    fn(r);
    ++count;
  }
  ::close(fd);
  return count;
}

void Wal::truncate() {
  if (fd_ >= 0) ::close(fd_);
  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_APPEND, 0644);
  if (fd_ < 0) throw std::runtime_error("wal: truncate/reopen failed");
}

}  // namespace carde
