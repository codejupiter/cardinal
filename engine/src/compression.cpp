#include "carde/compression.h"

#include <cstring>
#include "carde/bitstream.h"

namespace carde {
namespace {

inline uint64_t doubleToBits(double d) {
  uint64_t u;
  std::memcpy(&u, &d, sizeof(u));
  return u;
}
inline double bitsToDouble(uint64_t u) {
  double d;
  std::memcpy(&d, &u, sizeof(d));
  return d;
}

// Count leading/trailing zero bits of a 64-bit word (0 -> 64).
inline unsigned clz64(uint64_t x) { return x == 0 ? 64u : __builtin_clzll(x); }
inline unsigned ctz64(uint64_t x) { return x == 0 ? 64u : __builtin_ctzll(x); }

// Interpret the low `bits` of `v` as a two's-complement signed integer.
inline int64_t signExtend(uint64_t v, unsigned bits) {
  uint64_t mask = 1ull << (bits - 1);
  return static_cast<int64_t>((v ^ mask) - mask);
}

}  // namespace

std::vector<uint8_t> compress(const std::vector<Sample>& samples) {
  BitWriter w;
  // Header: number of samples as a fixed 32-bit count so the decoder knows
  // exactly how many to emit (avoids needing an end-of-stream sentinel).
  w.writeBits(static_cast<uint64_t>(samples.size()), 32);
  if (samples.empty()) return w.take();

  // ---- First sample: store raw ----
  int64_t prevTs = samples[0].ts_ms;
  int64_t prevDelta = 0;
  uint64_t prevBits = doubleToBits(samples[0].value);
  unsigned prevLeading = 0, prevTrailing = 0;
  bool haveBlock = false;

  w.writeBits(static_cast<uint64_t>(prevTs), 64);
  w.writeBits(prevBits, 64);

  for (size_t i = 1; i < samples.size(); ++i) {
    // ---- Timestamp: delta-of-delta ----
    int64_t delta = samples[i].ts_ms - prevTs;
    int64_t dod = delta - prevDelta;
    if (dod == 0) {
      w.writeBit(0);
    } else if (dod >= -64 && dod <= 63) {
      w.writeBits(0b10, 2);
      w.writeBits(static_cast<uint64_t>(dod) & 0x7F, 7);
    } else if (dod >= -256 && dod <= 255) {
      w.writeBits(0b110, 3);
      w.writeBits(static_cast<uint64_t>(dod) & 0x1FF, 9);
    } else if (dod >= -2048 && dod <= 2047) {
      w.writeBits(0b1110, 4);
      w.writeBits(static_cast<uint64_t>(dod) & 0xFFF, 12);
    } else {
      // Fallback stores the full 64-bit value of dod, so any input is exact.
      w.writeBits(0b1111, 4);
      w.writeBits(static_cast<uint64_t>(dod), 64);
    }
    prevDelta = delta;
    prevTs = samples[i].ts_ms;

    // ---- Value: XOR ----
    uint64_t bits = doubleToBits(samples[i].value);
    uint64_t x = bits ^ prevBits;
    if (x == 0) {
      w.writeBit(0);
    } else {
      w.writeBit(1);
      unsigned leading = clz64(x);
      unsigned trailing = ctz64(x);
      if (leading > 31) leading = 31;  // leading field is 5 bits
      if (haveBlock && leading >= prevLeading && trailing >= prevTrailing) {
        // Reuse the previous block's window of meaningful bits.
        w.writeBit(0);
        unsigned meaningful = 64 - prevLeading - prevTrailing;
        w.writeBits(x >> prevTrailing, meaningful);
      } else {
        // New window: 5 bits leading, 6 bits length, then the bits.
        w.writeBit(1);
        unsigned meaningful = 64 - leading - trailing;
        w.writeBits(leading, 5);
        w.writeBits(meaningful & 0x3F, 6);  // 64 wraps to 0; decoder maps 0->64
        w.writeBits(x >> trailing, meaningful);
        prevLeading = leading;
        prevTrailing = trailing;
        haveBlock = true;
      }
    }
    prevBits = bits;
  }
  return w.take();
}

std::vector<Sample> decompress(const std::vector<uint8_t>& data) {
  std::vector<Sample> out;
  if (data.empty()) return out;
  BitReader r(data);
  uint32_t n = static_cast<uint32_t>(r.readBits(32));
  if (n == 0) return out;
  // Never trust the count header for allocation: after the first sample, each
  // subsequent sample costs >= 2 bits, so a stream cannot encode more than
  // ~4x its byte length in samples. This bounds memory on corrupt input; the
  // BitReader throws when a lie about `n` runs past the actual bytes.
  size_t cap = data.size() * 4 + 1;
  out.reserve(n < cap ? n : cap);

  int64_t prevTs = static_cast<int64_t>(r.readBits(64));
  uint64_t prevBits = r.readBits(64);
  int64_t prevDelta = 0;
  unsigned prevLeading = 0, prevTrailing = 0;
  out.push_back({prevTs, bitsToDouble(prevBits)});

  for (uint32_t i = 1; i < n; ++i) {
    // ---- Timestamp ----
    int64_t dod;
    if (r.readBit() == 0) {
      dod = 0;
    } else if (r.readBit() == 0) {            // 10
      dod = signExtend(r.readBits(7), 7);
    } else if (r.readBit() == 0) {            // 110
      dod = signExtend(r.readBits(9), 9);
    } else if (r.readBit() == 0) {            // 1110
      dod = signExtend(r.readBits(12), 12);
    } else {                                  // 1111
      dod = static_cast<int64_t>(r.readBits(64));
    }
    int64_t delta = prevDelta + dod;
    int64_t ts = prevTs + delta;
    prevDelta = delta;
    prevTs = ts;

    // ---- Value ----
    uint64_t bits;
    if (r.readBit() == 0) {
      bits = prevBits;
    } else {
      unsigned leading, meaningful;
      if (r.readBit() == 0) {
        leading = prevLeading;
        meaningful = 64 - prevLeading - prevTrailing;
      } else {
        leading = static_cast<unsigned>(r.readBits(5));
        meaningful = static_cast<unsigned>(r.readBits(6));
        if (meaningful == 0) meaningful = 64;  // wrapped value
        prevLeading = leading;
        prevTrailing = 64 - leading - meaningful;
      }
      uint64_t x = r.readBits(meaningful);
      x <<= prevTrailing;
      bits = prevBits ^ x;
    }
    prevBits = bits;
    out.push_back({ts, bitsToDouble(bits)});
  }
  return out;
}

}  // namespace carde
