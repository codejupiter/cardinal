#pragma once
//
// bitstream.h — MSB-first bit-level reader/writer.
//
// The Gorilla encoders below operate one bit at a time (delta-of-delta
// timestamps and XOR'd floats), so we need a primitive that can pack and
// unpack arbitrary bit widths. We write most-significant-bit first so the
// encoded stream reads naturally when dumped as hex.
//
#include <cstdint>
#include <cstddef>
#include <vector>
#include <stdexcept>

namespace carde {

class BitWriter {
 public:
  // Append a single bit (the low bit of `bit`).
  void writeBit(uint64_t bit) {
    if (used_ == 0) {
      buf_.push_back(0);
    }
    if (bit & 1) {
      buf_.back() |= static_cast<uint8_t>(1u << (7 - used_));
    }
    used_ = (used_ + 1) & 7;
  }

  // Append the low `nbits` bits of `value`, MSB-first. nbits in [0,64].
  void writeBits(uint64_t value, unsigned nbits) {
    for (unsigned i = 0; i < nbits; ++i) {
      writeBit(value >> (nbits - 1 - i));
    }
  }

  const std::vector<uint8_t>& bytes() const { return buf_; }
  std::vector<uint8_t> take() { return std::move(buf_); }

 private:
  std::vector<uint8_t> buf_;
  unsigned used_ = 0;  // bits used in the current (last) byte, 0..7
};

class BitReader {
 public:
  BitReader(const uint8_t* data, size_t len) : data_(data), len_(len) {}
  explicit BitReader(const std::vector<uint8_t>& v) : data_(v.data()), len_(v.size()) {}

  uint64_t readBit() {
    if (bytePos_ >= len_) {
      throw std::out_of_range("BitReader: read past end");
    }
    uint64_t bit = (data_[bytePos_] >> (7 - bitPos_)) & 1u;
    if (++bitPos_ == 8) {
      bitPos_ = 0;
      ++bytePos_;
    }
    return bit;
  }

  uint64_t readBits(unsigned nbits) {
    uint64_t v = 0;
    for (unsigned i = 0; i < nbits; ++i) {
      v = (v << 1) | readBit();
    }
    return v;
  }

 private:
  const uint8_t* data_;
  size_t len_;
  size_t bytePos_ = 0;
  unsigned bitPos_ = 0;
};

}  // namespace carde
