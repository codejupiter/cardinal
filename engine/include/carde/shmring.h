#pragma once
//
// shmring.h — a lock-free single-producer/single-consumer ring buffer in a
// memory-mapped file, used as the ingest fast path: the Go control plane is
// the producer, this engine is the consumer, and no socket syscalls or
// serialization happen per sample.
//
// Correctness rests on a release/acquire pairing that holds *across processes*
// because MAP_SHARED gives both sides the same physical pages and we use
// 8-byte-aligned atomic ops on the shared head/tail words (compatible between
// C++ __atomic and Go sync/atomic on x86-64 TSO; the builtins emit the right
// barriers on weaker architectures too).
//
//   Layout (one header page, then the slot ring):
//     off 0    u32 magic ("CARD")        off 8   u64 capacity (power of two)
//     off 4    u32 version               off 16  u64 slot_size (24)
//     off 64   u64 head  (producer)      — own cache line
//     off 128  u64 tail  (consumer)      — own cache line
//     off 192  u64 dropped (producer)    — bumped when the ring is full
//     off 4096 ring data: capacity * {u64 series_id, i64 ts_ms, f64 value}
//
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>

namespace carde::shm {

constexpr uint32_t kMagic = 0x44524143;  // 'CARD' little-endian
constexpr uint32_t kVersion = 1;
constexpr size_t kDataOffset = 4096;
constexpr size_t kSlotSize = 24;  // u64 + i64 + f64

constexpr size_t kOffMagic = 0;
constexpr size_t kOffVersion = 4;
constexpr size_t kOffCapacity = 8;
constexpr size_t kOffSlotSize = 16;
constexpr size_t kOffHead = 64;
constexpr size_t kOffTail = 128;
constexpr size_t kOffDropped = 192;

struct Record {
  uint64_t series_id;
  int64_t ts_ms;
  double value;
};

// Total mapping size for a given slot capacity.
inline size_t mapSize(uint64_t capacity) { return kDataOffset + capacity * kSlotSize; }

class ShmRing {
 public:
  // Create (and zero) a ring at `path` with `capacity` slots (rounded up to a
  // power of two), or open an existing one. Returns nullptr on failure.
  static ShmRing* create(const std::string& path, uint64_t capacity);
  static ShmRing* open(const std::string& path);
  ~ShmRing();

  // Producer side (used by the C++ unit test / benchmark; Go is the real
  // producer in production). Returns false if the ring is full. This is a pure
  // probe — it does NOT record a drop, because the caller's policy decides
  // whether a full ring means "retry" or "drop". A fire-and-forget producer
  // calls recordDrop() when it gives up; a backpressuring one just retries.
  bool tryPush(const Record& r);

  // Record that `n` samples were dropped (full-ring give-ups), as telemetry
  // visible to the consumer/monitoring.
  void recordDrop(uint64_t n = 1);

  // Consumer side: drain up to `maxBatch` records, invoking `fn` for each.
  // Returns the number drained.
  size_t poll(const std::function<void(const Record&)>& fn, size_t maxBatch);

  uint64_t capacity() const { return capacity_; }
  uint64_t dropped() const;

 private:
  ShmRing() = default;
  uint8_t* base_ = nullptr;
  size_t map_size_ = 0;
  uint64_t capacity_ = 0;
  uint64_t mask_ = 0;

  uint64_t* word(size_t off) { return reinterpret_cast<uint64_t*>(base_ + off); }
  uint8_t* slot(uint64_t idx) { return base_ + kDataOffset + (idx & mask_) * kSlotSize; }
};

}  // namespace carde::shm
