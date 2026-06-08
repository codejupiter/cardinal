#pragma once
//
// engine.h — the storage engine: per-series head blocks that seal into
// immutable compressed chunks, a WAL for durability, and range queries with
// server-side aggregation.
//
// Concurrency note: v1 serializes engine operations behind a single mutex.
// The production design is single-writer-per-shard with seqlock reads over
// immutable chunks (see docs/design.md); the data model here (immutable
// sealed chunks + a small open buffer) is already shaped for that move.
//
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "carde/compression.h"
#include "carde/wal.h"

namespace carde {

enum class Agg : uint8_t {
  Raw = 0, Sum = 1, Min = 2, Max = 3, Avg = 4, Count = 5, Rate = 6,
};

struct QueryResult {
  // For Raw: the matching samples. For aggregations: a single Sample whose
  // value is the aggregate (ts_ms = end of range) and `points` is empty.
  std::vector<Sample> points;
  std::optional<double> scalar;
};

struct EngineStats {
  uint64_t series = 0;
  uint64_t samples = 0;       // total appended
  uint64_t chunks = 0;        // sealed chunks across all series
  uint64_t chunk_bytes = 0;   // compressed bytes on disk-equivalent
};

class Engine {
 public:
  // wal_path empty => durability disabled (used by unit tests/benchmarks).
  explicit Engine(std::string wal_path = "", size_t chunk_samples = 128);

  // Replay an existing WAL into head blocks. Returns records recovered.
  size_t recover();

  // Append one sample to a series. Ascending ts per series is assumed.
  void append(uint64_t series_id, int64_t ts_ms, double value);

  // Query a series over [start_ms, end_ms] (inclusive) with an aggregation.
  QueryResult query(uint64_t series_id, int64_t start_ms, int64_t end_ms, Agg agg);

  EngineStats stats();

 private:
  struct Chunk {
    int64_t min_ts, max_ts;
    std::vector<uint8_t> data;  // Gorilla-compressed run
  };
  struct Series {
    std::vector<Chunk> chunks;     // sealed, immutable, ascending by time
    std::vector<Sample> open;      // not-yet-sealed tail
  };

  void seal(Series& s);  // compress `open` into a chunk
  void applyNoLog(uint64_t series_id, int64_t ts_ms, double value);  // shared by append/recover

  std::mutex mu_;
  std::map<uint64_t, Series> series_;
  std::unique_ptr<Wal> wal_;
  size_t chunk_samples_;
  EngineStats stats_;
};

}  // namespace carde
