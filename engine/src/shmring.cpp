#include "carde/shmring.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstring>

namespace carde::shm {
namespace {

uint64_t roundUpPow2(uint64_t x) {
  if (x < 2) return 1;
  --x;
  x |= x >> 1; x |= x >> 2; x |= x >> 4;
  x |= x >> 8; x |= x >> 16; x |= x >> 32;
  return x + 1;
}

inline uint64_t loadAcquire(uint64_t* p) { return __atomic_load_n(p, __ATOMIC_ACQUIRE); }
inline uint64_t loadRelaxed(uint64_t* p) { return __atomic_load_n(p, __ATOMIC_RELAXED); }
inline void storeRelease(uint64_t* p, uint64_t v) { __atomic_store_n(p, v, __ATOMIC_RELEASE); }

}  // namespace

ShmRing* ShmRing::create(const std::string& path, uint64_t capacity) {
  capacity = roundUpPow2(capacity);
  size_t sz = mapSize(capacity);
  int fd = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
  if (fd < 0) return nullptr;
  if (::ftruncate(fd, static_cast<off_t>(sz)) != 0) { ::close(fd); return nullptr; }
  void* m = ::mmap(nullptr, sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  ::close(fd);
  if (m == MAP_FAILED) return nullptr;

  auto* r = new ShmRing();
  r->base_ = static_cast<uint8_t*>(m);
  r->map_size_ = sz;
  r->capacity_ = capacity;
  r->mask_ = capacity - 1;
  // Initialize header. Zero head/tail/dropped first, then publish magic last.
  storeRelease(r->word(kOffHead), 0);
  storeRelease(r->word(kOffTail), 0);
  storeRelease(r->word(kOffDropped), 0);
  *r->word(kOffCapacity) = capacity;
  *r->word(kOffSlotSize) = kSlotSize;
  uint32_t ver = kVersion;
  std::memcpy(r->base_ + kOffVersion, &ver, 4);
  uint32_t magic = kMagic;
  __atomic_store_n(reinterpret_cast<uint32_t*>(r->base_ + kOffMagic), magic, __ATOMIC_RELEASE);
  return r;
}

ShmRing* ShmRing::open(const std::string& path) {
  int fd = ::open(path.c_str(), O_RDWR);
  if (fd < 0) return nullptr;
  struct stat st {};
  if (::fstat(fd, &st) != 0 || st.st_size < static_cast<off_t>(kDataOffset)) { ::close(fd); return nullptr; }
  void* m = ::mmap(nullptr, st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  ::close(fd);
  if (m == MAP_FAILED) return nullptr;
  auto* base = static_cast<uint8_t*>(m);
  uint32_t magic;
  std::memcpy(&magic, base + kOffMagic, 4);
  if (magic != kMagic) { ::munmap(m, st.st_size); return nullptr; }

  auto* r = new ShmRing();
  r->base_ = base;
  r->map_size_ = st.st_size;
  r->capacity_ = *r->word(kOffCapacity);
  r->mask_ = r->capacity_ - 1;
  return r;
}

ShmRing::~ShmRing() {
  if (base_) ::munmap(base_, map_size_);
}

bool ShmRing::tryPush(const Record& rec) {
  uint64_t* head = word(kOffHead);
  uint64_t* tail = word(kOffTail);
  uint64_t h = loadRelaxed(head);          // producer owns head
  uint64_t t = loadAcquire(tail);          // see consumer's progress
  if (h - t >= capacity_) {                // full
    return false;
  }
  uint8_t* s = slot(h);
  std::memcpy(s + 0, &rec.series_id, 8);
  std::memcpy(s + 8, &rec.ts_ms, 8);
  std::memcpy(s + 16, &rec.value, 8);
  storeRelease(head, h + 1);               // publish slot
  return true;
}

void ShmRing::recordDrop(uint64_t n) {
  uint64_t* d = word(kOffDropped);
  storeRelease(d, loadRelaxed(d) + n);
}

size_t ShmRing::poll(const std::function<void(const Record&)>& fn, size_t maxBatch) {
  uint64_t* head = word(kOffHead);
  uint64_t* tail = word(kOffTail);
  uint64_t t = loadRelaxed(tail);          // consumer owns tail
  size_t drained = 0;
  while (drained < maxBatch) {
    uint64_t h = loadAcquire(head);        // see producer's publishes
    if (t == h) break;                     // empty
    uint8_t* s = slot(t);
    Record r;
    std::memcpy(&r.series_id, s + 0, 8);
    std::memcpy(&r.ts_ms, s + 8, 8);
    std::memcpy(&r.value, s + 16, 8);
    fn(r);
    ++t;
    storeRelease(tail, t);                 // release the slot
    ++drained;
  }
  return drained;
}

uint64_t ShmRing::dropped() const {
  return __atomic_load_n(reinterpret_cast<uint64_t*>(base_ + kOffDropped), __ATOMIC_RELAXED);
}

}  // namespace carde::shm
