// Streams the columns of a Parquet file as Arrow batches of 65,536 rows through
// the reader's RecordBatchReader, and reads every byte of every buffer of every
// batch. With --digest it prints the per-column digests of the real-data check
// instead (the lines of stream_common.py): the same bytes as zarrow-stream's
// --digest output.
//
//   arrow-cpp-stream [--digest] [--default-threads] [--columns A,B,...] FILE
//
// Flat columns only. One thread unless --default-threads, which turns on the
// reader's multithreaded mode as pyarrow's read_table does.

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <parquet/properties.h>

#include <cstdio>
#include <cstring>
#include <iostream>
#include <numeric>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "sha256.h"

namespace {

constexpr int64_t kBatchRows = 65536;

// Reads every byte of a buffer, as a consumer does, and folds it into one word.
uint64_t touch_buffer(const arrow::Buffer& buffer) {
  const uint8_t* data = buffer.data();
  const int64_t size = buffer.size();
  uint64_t acc = 0;
  int64_t i = 0;
  for (; i + 8 <= size; i += 8) {
    uint64_t word;
    std::memcpy(&word, data + i, 8);
    acc ^= word;
  }
  for (; i < size; ++i) acc ^= data[i];
  return acc;
}

uint64_t touch_array(const arrow::ArrayData& data) {
  uint64_t acc = 0;
  for (const auto& buffer : data.buffers) {
    if (buffer) acc ^= touch_buffer(*buffer);
  }
  for (const auto& child : data.child_data) acc ^= touch_array(*child);
  return acc;
}

struct FieldDigest {
  int64_t rows = 0;
  int64_t nulls = 0;
  Sha256 validity;
  Sha256 lengths;
  Sha256 values;
};

template <typename BinaryArray>
void add_binary(const BinaryArray& array, FieldDigest& field) {
  std::vector<uint8_t> lengths;
  std::vector<uint8_t> values;
  for (int64_t i = 0; i < array.length(); ++i) {
    if (array.IsNull(i)) continue;
    const auto length = static_cast<uint32_t>(array.value_length(i));
    for (int shift = 0; shift < 32; shift += 8) lengths.push_back(static_cast<uint8_t>(length >> shift));
    const auto* bytes = array.value_data()->data() + array.value_offset(i);
    values.insert(values.end(), bytes, bytes + length);
  }
  field.lengths.update(lengths.data(), lengths.size());
  field.values.update(values.data(), values.size());
}

void add_column(const arrow::Array& array, FieldDigest& field) {
  field.rows += array.length();
  field.nulls += array.null_count();
  std::vector<uint8_t> validity(static_cast<size_t>(array.length()));
  for (int64_t i = 0; i < array.length(); ++i) validity[i] = array.IsValid(i) ? 1 : 0;
  field.validity.update(validity.data(), validity.size());

  switch (array.type_id()) {
    case arrow::Type::BOOL: {
      const auto& bools = static_cast<const arrow::BooleanArray&>(array);
      std::vector<uint8_t> values;
      for (int64_t i = 0; i < bools.length(); ++i) {
        if (bools.IsValid(i)) values.push_back(bools.Value(i) ? 1 : 0);
      }
      field.values.update(values.data(), values.size());
      return;
    }
    case arrow::Type::STRING:
    case arrow::Type::BINARY:
      add_binary(static_cast<const arrow::BinaryArray&>(array), field);
      return;
    case arrow::Type::LARGE_STRING:
    case arrow::Type::LARGE_BINARY:
      add_binary(static_cast<const arrow::LargeBinaryArray&>(array), field);
      return;
    default:
      break;
  }
  const auto* fixed = dynamic_cast<const arrow::FixedWidthType*>(array.type().get());
  if (!fixed || fixed->bit_width() % 8) throw std::runtime_error("unsupported type " + array.type()->ToString());
  const int width = fixed->bit_width() / 8;
  const auto& data = *array.data();
  std::vector<uint8_t> values;
  for (int64_t i = 0; i < array.length(); ++i) {
    if (array.IsNull(i)) continue;
    const uint8_t* bytes = data.buffers[1]->data() + (data.offset + i) * width;
    values.insert(values.end(), bytes, bytes + width);
  }
  field.values.update(values.data(), values.size());
}

}  // namespace

int main(int argc, char** argv) {
  bool digest = false;
  bool default_threads = false;
  std::string columns;
  std::string path;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--digest") {
      digest = true;
    } else if (arg == "--default-threads") {
      default_threads = true;
    } else if (arg == "--columns" && i + 1 < argc) {
      columns = argv[++i];
    } else {
      path = arg;
    }
  }
  if (path.empty()) {
    std::cerr << "usage: arrow-cpp-stream [--digest] [--default-threads] [--columns A,B] FILE\n";
    return 2;
  }
  try {
    auto input = arrow::io::ReadableFile::Open(path).ValueOrDie();
    parquet::ReaderProperties properties;
    parquet::arrow::FileReaderBuilder builder;
    if (!builder.Open(input, properties).ok()) return 1;
    auto reader = builder.Build().ValueOrDie();
    reader->set_use_threads(default_threads);
    reader->set_batch_size(kBatchRows);

    std::shared_ptr<arrow::Schema> file_schema;
    if (!reader->GetSchema(&file_schema).ok()) return 1;
    std::vector<int> column_indices;
    if (columns.empty()) {
      column_indices.resize(file_schema->num_fields());
      std::iota(column_indices.begin(), column_indices.end(), 0);
    } else {
      std::vector<bool> wanted(file_schema->num_fields(), false);
      std::istringstream names(columns);
      std::string name;
      while (std::getline(names, name, ',')) {
        const int index = file_schema->GetFieldIndex(name);
        if (index < 0) {
          std::cerr << "unknown column " << name << "\n";
          return 2;
        }
        wanted[index] = true;
      }
      for (int i = 0; i < file_schema->num_fields(); ++i) {
        if (wanted[i]) column_indices.push_back(i);
      }
    }
    if (column_indices.empty()) return 2;
    std::vector<int> row_groups(reader->num_row_groups());
    std::iota(row_groups.begin(), row_groups.end(), 0);

    auto batches = reader->GetRecordBatchReader(row_groups, column_indices).ValueOrDie();
    const auto& out_schema = batches->schema();
    std::vector<FieldDigest> fields(digest ? out_schema->num_fields() : 0);
    int64_t rows = 0;
    int64_t count = 0;
    uint64_t acc = 0;
    while (true) {
      auto batch = batches->Next().ValueOrDie();
      if (!batch) break;
      ++count;
      rows += batch->num_rows();
      for (int c = 0; c < batch->num_columns(); ++c) {
        if (digest) {
          add_column(*batch->column(c), fields[c]);
        } else {
          acc ^= touch_array(*batch->column(c)->data());
        }
      }
    }
    std::printf("pass rows=%lld batches=%lld\n", static_cast<long long>(rows), static_cast<long long>(count));
    if (!digest) {
      std::printf("sum=%llx\n", static_cast<unsigned long long>(acc));
      return 0;
    }
    for (int c = 0; c < out_schema->num_fields(); ++c) {
      FieldDigest& field = fields[c];
      std::printf("FIELD %d %s %lld %lld %s %s %s\n", c, out_schema->field(c)->name().c_str(),
                  static_cast<long long>(field.rows), static_cast<long long>(field.nulls),
                  field.validity.hex().c_str(), field.lengths.hex().c_str(), field.values.hex().c_str());
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
  return 0;
}
