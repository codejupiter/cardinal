#pragma once
//
// protocol.h — the framed binary protocol spoken over the Unix domain socket
// between the Go control plane and the C++ engine.
//
// Frame:    [u32 length][payload]            (length excludes itself)
// Request:  [u8 op][op-specific body]
// Response: [u8 status][status-specific body]   (status 0 == OK)
//
// All multi-byte integers are little-endian. This is the Phase-1 transport;
// the ingest fast path is later replaced by a shared-memory ring buffer
// (see docs/design.md) while query/admin stay on this protocol.
//
#include <cstdint>

namespace carde::proto {

enum Op : uint8_t {
  kPing = 0,
  kWrite = 1,   // u32 count, count*(u64 sid, i64 ts, f64 val)
  kQuery = 2,   // u64 sid, i64 start, i64 end, u8 agg
  kStats = 3,   // (no body)
};

enum Status : uint8_t {
  kOk = 0,
  kBadRequest = 1,
  kInternal = 2,
};

constexpr uint32_t kMaxFrame = 64u * 1024 * 1024;  // 64 MiB guard

}  // namespace carde::proto
