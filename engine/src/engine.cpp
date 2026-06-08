#include "carde/engine.h"

#include "carde/simd.h"

#include <algorithm>

namespace carde {

Engine::Engine(std::string wal_path, size_t chunk_samples)
    : chunk_samples_(chunk_samples == 0 ? 128 : chunk_samples) {
  if (!wal_path.empty()) {
    wal_ = std::make_unique<Wal>(wal_path);
  }
}

size_t Engine::recover() {
  if (!wal_) return 0;
  std::lock_guard<std::mutex> lk(mu_);
  size_t n = Wal::replay(wal_->path(), [this](const WalRecord& r) {
    applyNoLog(r.series_id, r.ts_ms, r.value);  // do NOT re-log on replay
  });
  return n;
}

void Engine::applyNoLog(uint64_t series_id, int64_t ts_ms, double value) {
  auto& s = series_[series_id];
  if (s.chunks.empty() && s.open.empty()) stats_.series++;
  s.open.push_back({ts_ms, value});
  stats_.samples++;
  if (s.open.size() >= chunk_samples_) seal(s);
}

void Engine::seal(Series& s) {
  if (s.open.empty()) return;
  Chunk c;
  c.min_ts = s.open.front().ts_ms;
  c.max_ts = s.open.back().ts_ms;
  c.data = compress(s.open);
  stats_.chunks++;
  stats_.chunk_bytes += c.data.size();
  s.chunks.push_back(std::move(c));
  s.open.clear();
}

void Engine::append(uint64_t series_id, int64_t ts_ms, double value) {
  std::lock_guard<std::mutex> lk(mu_);
  if (wal_) wal_->append(WalRecord{series_id, ts_ms, value});
  applyNoLog(series_id, ts_ms, value);
}

QueryResult Engine::query(uint64_t series_id, int64_t start_ms, int64_t end_ms, Agg agg) {
  std::lock_guard<std::mutex> lk(mu_);
  QueryResult out;
  auto it = series_.find(series_id);
  if (it == series_.end()) {
    if (agg != Agg::Raw) out.scalar = 0.0;
    return out;
  }
  const Series& s = it->second;

  std::vector<Sample> hits;
  for (const auto& c : s.chunks) {
    if (c.max_ts < start_ms || c.min_ts > end_ms) continue;  // prune
    for (const auto& smp : decompress(c.data)) {
      if (smp.ts_ms >= start_ms && smp.ts_ms <= end_ms) hits.push_back(smp);
    }
  }
  for (const auto& smp : s.open) {
    if (smp.ts_ms >= start_ms && smp.ts_ms <= end_ms) hits.push_back(smp);
  }

  // Raw output and Rate need time order; pure reductions don't, so we skip the
  // sort for them and feed a contiguous value buffer to the SIMD reducer.
  if (agg == Agg::Raw || agg == Agg::Rate) {
    std::sort(hits.begin(), hits.end(),
              [](const Sample& a, const Sample& b) { return a.ts_ms < b.ts_ms; });
  }

  if (agg == Agg::Raw) {
    out.points = std::move(hits);
    return out;
  }
  if (hits.empty()) {
    out.scalar = 0.0;
    return out;
  }
  if (agg == Agg::Count) {
    out.scalar = static_cast<double>(hits.size());
    return out;
  }
  if (agg == Agg::Rate) {
    double dv = hits.back().value - hits.front().value;
    double dt = static_cast<double>(hits.back().ts_ms - hits.front().ts_ms) / 1000.0;
    out.scalar = dt > 0 ? dv / dt : 0.0;
    return out;
  }

  // Sum / Min / Max / Avg: vectorized reduction over a contiguous buffer.
  std::vector<double> vals;
  vals.reserve(hits.size());
  for (const auto& h : hits) vals.push_back(h.value);
  switch (agg) {
    case Agg::Sum:
      out.scalar = simd::reduce(vals.data(), vals.size(), simd::Op::Sum);
      break;
    case Agg::Min:
      out.scalar = simd::reduce(vals.data(), vals.size(), simd::Op::Min);
      break;
    case Agg::Max:
      out.scalar = simd::reduce(vals.data(), vals.size(), simd::Op::Max);
      break;
    case Agg::Avg:
      out.scalar = simd::reduce(vals.data(), vals.size(), simd::Op::Sum) /
                   static_cast<double>(vals.size());
      break;
    default:
      break;
  }
  return out;
}

EngineStats Engine::stats() {
  std::lock_guard<std::mutex> lk(mu_);
  return stats_;
}

}  // namespace carde
