// Compiles snappy's compressor and decompressor with the `memset` of snappy_fill.h, and adds
// a decoder that stops where its input or its output ends and goes on from there.

#include "snappy_fill.h"

#include "snappy.cc"

// Decodes the elements of a raw Snappy block that `input` holds, from the byte after the
// block's length on, to `window + *at`, while they fit below `window + limit`. The bytes
// before `*at` are the output before them, which a copy may take from. `*literal` is what is
// left of a literal that did not fit, and zero at first. Sets `*used` to the bytes of `input`
// that were read. Returns 0; 1 for an element that no block has; and 2 for a copy from before
// the window, which it leaves unread.
extern "C" int zparq_snappy_decode_part(const unsigned char* input, size_t size, size_t* used, unsigned char* window, size_t* at, size_t limit, size_t* literal) {
  const uint8_t* ip = input;
  const uint8_t* const end = input + size;
  ptrdiff_t op = static_cast<ptrdiff_t>(*at);
  int result = 0;
  for (;;) {
    if (*literal > 0) {
      const size_t count = std::min(*literal, std::min<size_t>(end - ip, limit - op));
      std::memcpy(window + op, ip, count);
      ip += count;
      op += count;
      *literal -= count;
      if (*literal > 0) break;
    }
    // Snappy's own loop, which leaves the last bytes of its input and output, long literals,
    // and far copies. Its limit is so far below the end that a move of a block may pass it.
    const auto stop = snappy::DecompressBranchless(ip, end, op, reinterpret_cast<char*>(window), static_cast<ptrdiff_t>(limit - std::min<size_t>(snappy::kSlopBytes - 1, limit)));
    ip = stop.first;
    op = stop.second;
    if (ip == end) break;
    const size_t tag = *ip;
    const size_t left = end - ip;
    if ((tag & 3) == 0) {
      size_t length = tag >> 2;
      size_t extra = 0;
      if (length >= 60) {
        extra = length - 59;
        if (left < 1 + extra) break;
        length = 0;
        for (size_t i = 0; i < extra; ++i) length |= static_cast<size_t>(ip[1 + i]) << (8 * i);
      }
      ip += 1 + extra;
      *literal = length + 1;
      continue;
    }
    const size_t taken = (tag & 3) == 3 ? 5 : (tag & 3) + 1;
    if (left < taken) break;
    const size_t length = (tag & 3) == 1 ? 4 + ((tag >> 2) & 7) : (tag >> 2) + 1;
    size_t offset = (tag & 3) == 1 ? (tag >> 5) << 8 : 0;
    for (size_t i = 1; i < taken; ++i) offset |= static_cast<size_t>(ip[i]) << (8 * (i - 1));
    if (length > limit - op) break;
    if (offset == 0) {
      result = 1;
      break;
    }
    if (offset > static_cast<size_t>(op)) {
      result = 2;
      break;
    }
    for (size_t i = 0; i < length; ++i) window[op + i] = window[op + i - offset];
    op += length;
    ip += taken;
  }
  *used = ip - input;
  *at = static_cast<size_t>(op);
  return result;
}
