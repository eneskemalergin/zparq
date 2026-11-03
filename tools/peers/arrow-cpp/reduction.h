// The value reductions of the arrow-cpp scanners. scan.cpp reads Parquet
// column values and arrow_scan.cpp reads Arrow arrays; both reduce a value the
// same way: integers sum their values, doubles their IEEE-754 bit patterns, and
// byte arrays their lengths or, with bytes_sum, their bytes. Sums wrap modulo 2^64.

#pragma once

#include <cstdint>
#include <cstring>
#include <string_view>

namespace reduction {

inline uint64_t of_int(int64_t value) { return static_cast<uint64_t>(value); }

inline uint64_t of_double(double value) {
  uint64_t bits;
  std::memcpy(&bits, &value, sizeof bits);
  return bits;
}

inline uint64_t of_bytes(std::string_view value, bool bytes_sum) {
  if (!bytes_sum) return value.size();
  uint64_t sum = 0;
  for (const char c : value) sum += static_cast<unsigned char>(c);
  return sum;
}

}  // namespace reduction
