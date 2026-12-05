// Included before snappy.cc, which clears a hash table for every block it compresses. The
// `memset` that Zig links writes one byte at a time; this one writes 64.

#ifndef ZPARQ_SNAPPY_FILL_H_
#define ZPARQ_SNAPPY_FILL_H_

#include <cstddef>
#include <cstring>

static inline void* zparq_fill(void* to, int value, std::size_t size) {
  typedef unsigned char Block __attribute__((vector_size(64), aligned(1), may_alias));
  unsigned char* bytes = static_cast<unsigned char*>(to);
  const unsigned char byte = static_cast<unsigned char>(value);
  const Block block = Block{} + byte;
  for (; size >= sizeof(Block); bytes += sizeof(Block), size -= sizeof(Block)) {
    *reinterpret_cast<Block*>(bytes) = block;
    // Without this the compiler turns the loop back into a call of `memset`.
    __asm__ volatile("" ::: "memory");
  }
  for (; size > 0; ++bytes, --size) {
    *bytes = byte;
    __asm__ volatile("" ::: "memory");
  }
  return to;
}

#define memset(to, value, size) zparq_fill(to, value, size)

#endif
