// Decodes a raw Snappy block whose bytes arrive in pieces. Snappy's C interface takes
// the whole block in memory; its C++ interface reads from a `Source`.

#include <cstddef>

#include "snappy-sinksource.h"
#include "snappy.h"

namespace {

// Returns the next piece of the block and its length, or null when it cannot be read.
// A piece stays valid until the next call.
typedef const char* (*NextPiece)(void* context, size_t* length);

class PieceSource : public snappy::Source {
 public:
  PieceSource(void* context, NextPiece next, size_t length)
      : context_(context), next_(next), left_(length), piece_(nullptr), in_piece_(0) {}

  size_t Available() const override { return left_; }

  const char* Peek(size_t* length) override {
    if (in_piece_ == 0 && left_ > 0) {
      piece_ = next_(context_, &in_piece_);
      if (piece_ == nullptr) in_piece_ = left_ = 0;
      if (in_piece_ > left_) in_piece_ = left_;
    }
    *length = in_piece_;
    return piece_;
  }

  void Skip(size_t n) override {
    piece_ += n;
    in_piece_ -= n;
    left_ -= n;
  }

 private:
  void* context_;
  NextPiece next_;
  size_t left_;
  const char* piece_;
  size_t in_piece_;
};

}  // namespace

// Decodes a block of `length` bytes into the `size` bytes at `output`. Returns 0 on
// success, 1 when the block is malformed or a piece cannot be read, and 2 when the
// block declares another size. The declared size is checked before anything is
// written, since the decoder writes up to it. It is a varint of at most 5 bytes, so
// the first piece must hold 5 bytes or the whole block.
extern "C" int zparq_snappy_uncompress_pieces(void* context, NextPiece next, size_t length, char* output, size_t size) {
  PieceSource source(context, next, length);
  size_t first = 0;
  const char* piece = source.Peek(&first);
  size_t declared = 0;
  if (first == 0 || !snappy::GetUncompressedLength(piece, first, &declared)) return 1;
  if (declared != size) return 2;
  return snappy::RawUncompress(&source, output) ? 0 : 1;
}
