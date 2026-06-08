#pragma once
//
// compression.h — Gorilla-style time-series compression.
//
// Timestamps: delta-of-delta with the bucketed bit-length encoding from the
//   Facebook Gorilla paper (regular scrape intervals collapse to ~1 bit each).
// Values:     XOR against the previous value, storing leading/trailing zero
//   runs so that slowly-changing gauges and flat counters compress hard.
//
// compress(samples) -> bytes  and  decompress(bytes) -> samples  are exact
// inverses for any input; this invariant is pinned by property tests.
//
#include <cstdint>
#include <vector>

namespace carde {

struct Sample {
  int64_t ts_ms;
  double value;
  bool operator==(const Sample& o) const {
    return ts_ms == o.ts_ms && value == o.value;
  }
};

// Encode a run of samples (assumed ascending by ts_ms) into a compact buffer.
std::vector<uint8_t> compress(const std::vector<Sample>& samples);

// Exact inverse of compress().
std::vector<Sample> decompress(const std::vector<uint8_t>& data);

}  // namespace carde
