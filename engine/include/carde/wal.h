#pragma once
//
// wal.h — append-only write-ahead log for crash recovery.
//
// Every accepted sample is appended (and fsync'd, per durability policy)
// before the engine acks the write, so an unclean shutdown loses nothing that
// was acknowledged. Records are length-prefixed and CRC32-checked; a torn or
// corrupt tail is detected and the log is truncated at the last good record.
//
//   record := [u32 payload_len][u32 crc32(payload)][payload]
//   payload := [u64 series_id][i64 ts_ms][f64 value]
//
#include <cstdint>
#include <functional>
#include <string>

namespace carde {

struct WalRecord {
  uint64_t series_id;
  int64_t ts_ms;
  double value;
};

uint32_t crc32(const uint8_t* data, size_t len);

class Wal {
 public:
  explicit Wal(std::string path, bool sync_on_write = true);
  ~Wal();

  Wal(const Wal&) = delete;
  Wal& operator=(const Wal&) = delete;

  // Append one record. Throws on I/O error. fsyncs if sync_on_write.
  void append(const WalRecord& rec);

  // Replay all intact records from `path`, invoking `fn` for each, in order.
  // Stops cleanly at the first corrupt/torn record. Returns count replayed.
  static size_t replay(const std::string& path,
                       const std::function<void(const WalRecord&)>& fn);

  // Drop all log contents (called after head blocks are flushed to chunks).
  void truncate();

  const std::string& path() const { return path_; }

 private:
  std::string path_;
  bool sync_;
  int fd_ = -1;
};

}  // namespace carde
