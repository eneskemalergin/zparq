// Official Parquet C++ reader: Apache Arrow libparquet 25.0.1
// (the library inside the PyArrow wheel). One thread.
//
// This is parquet::TypedColumnReader::ReadBatch, the column API in
// parquet/column_reader.h. Dictionary pages come back decoded. The file
// bytes stay in the caller's buffer; each repeat opens a reader on that
// buffer and reduces one column.

#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <parquet/api/reader.h>

namespace {

struct Reduced {
  int64_t rows = 0;
  int64_t nulls = 0;
  uint64_t acc = 0;
};

int column_index(const parquet::FileMetaData& meta, const std::string& name) {
  const parquet::SchemaDescriptor* schema = meta.schema();
  for (int i = 0; i < schema->num_columns(); ++i) {
    if (schema->Column(i)->name() == name) return i;
  }
  throw std::runtime_error("missing column " + name);
}

template <typename T, typename Reduce>
void read_batch(parquet::TypedColumnReader<T>* reader, int16_t max_def, Reduce reduce,
                Reduced& out) {
  constexpr int64_t k_batch = 64 * 1024;
  std::vector<int16_t> defs(static_cast<size_t>(k_batch));
  std::vector<typename T::c_type> values(static_cast<size_t>(k_batch));
  while (true) {
    int64_t values_read = 0;
    const int64_t levels =
        reader->ReadBatch(k_batch, defs.data(), nullptr, values.data(), &values_read);
    if (levels <= 0) break;
    int64_t value_index = 0;
    for (int64_t i = 0; i < levels; ++i) {
      if (defs[static_cast<size_t>(i)] != max_def) {
        out.nulls += 1;
        continue;
      }
      reduce(values[static_cast<size_t>(value_index)], out);
      value_index += 1;
    }
    if (value_index != values_read) throw std::runtime_error("value count mismatch");
    out.rows += levels;
  }
}

void read_bool(parquet::TypedColumnReader<parquet::BooleanType>* reader, int16_t max_def,
               Reduced& out) {
  constexpr int64_t k_batch = 64 * 1024;
  std::vector<int16_t> defs(static_cast<size_t>(k_batch));
  std::unique_ptr<bool[]> values(new bool[static_cast<size_t>(k_batch)]);
  while (true) {
    int64_t values_read = 0;
    const int64_t levels =
        reader->ReadBatch(k_batch, defs.data(), nullptr, values.get(), &values_read);
    if (levels <= 0) break;
    int64_t value_index = 0;
    for (int64_t i = 0; i < levels; ++i) {
      if (defs[static_cast<size_t>(i)] != max_def) {
        out.nulls += 1;
        continue;
      }
      if (values[static_cast<size_t>(value_index)]) out.acc += 1;
      value_index += 1;
    }
    if (value_index != values_read) throw std::runtime_error("value count mismatch");
    out.rows += levels;
  }
}

Reduced scan(const uint8_t* data, size_t len, const std::string& column, bool bytes_sum) {
  auto buffer = arrow::Buffer::Wrap(data, static_cast<int64_t>(len));
  auto source = std::make_shared<arrow::io::BufferReader>(buffer);
  auto reader = parquet::ParquetFileReader::Open(source);
  const int index = column_index(*reader->metadata(), column);

  Reduced out;
  const int groups = reader->metadata()->num_row_groups();
  for (int group = 0; group < groups; ++group) {
    auto column_reader = reader->RowGroup(group)->Column(index);
    const parquet::ColumnDescriptor* descr = column_reader->descr();
    if (descr->max_repetition_level() != 0) {
      throw std::runtime_error("nested column is outside this scan");
    }
    const int16_t max_def = descr->max_definition_level();
    switch (descr->physical_type()) {
      case parquet::Type::INT64:
        read_batch<parquet::Int64Type>(
            static_cast<parquet::TypedColumnReader<parquet::Int64Type>*>(column_reader.get()),
            max_def,
            [](int64_t value, Reduced& reduced) {
              reduced.acc += static_cast<uint64_t>(value);
            },
            out);
        break;
      case parquet::Type::DOUBLE:
        read_batch<parquet::DoubleType>(
            static_cast<parquet::TypedColumnReader<parquet::DoubleType>*>(column_reader.get()),
            max_def,
            [](double value, Reduced& reduced) {
              uint64_t bits;
              std::memcpy(&bits, &value, sizeof bits);
              reduced.acc += bits;
            },
            out);
        break;
      case parquet::Type::BOOLEAN:
        read_bool(
            static_cast<parquet::TypedColumnReader<parquet::BooleanType>*>(column_reader.get()),
            max_def, out);
        break;
      case parquet::Type::BYTE_ARRAY:
        read_batch<parquet::ByteArrayType>(
            static_cast<parquet::TypedColumnReader<parquet::ByteArrayType>*>(
                column_reader.get()),
            max_def,
            [bytes_sum](const parquet::ByteArray& value, Reduced& reduced) {
              if (!bytes_sum) {
                reduced.acc += value.len;
                return;
              }
              for (uint32_t i = 0; i < value.len; ++i) reduced.acc += value.ptr[i];
            },
            out);
        break;
      default:
        throw std::runtime_error("unsupported physical type " +
                                 parquet::TypeToString(descr->physical_type()));
    }
  }
  return out;
}

std::string load(const std::string& path) {
  std::ifstream in(path, std::ios::binary | std::ios::ate);
  if (!in) throw std::runtime_error("read " + path);
  const auto size = in.tellg();
  if (size < 0) throw std::runtime_error("read " + path);
  std::string data(static_cast<size_t>(size), '\0');
  in.seekg(0);
  in.read(data.data(), size);
  if (!in) throw std::runtime_error("read " + path);
  return data;
}

}  // namespace

int main(int argc, char** argv) {
  // --reduction bytes_sum_mod64 sums the bytes of a byte-array column instead of its lengths.
  bool bytes_sum = false;
  int first = 1;
  if (argc >= 3 && std::string(argv[1]) == "--reduction" && std::string(argv[2]) == "bytes_sum_mod64") {
    bytes_sum = true;
    first = 3;
  }
  if (argc - first < 3) {
    std::cerr << "usage: parquet_scan [--reduction bytes_sum_mod64] <file> <column> <repeats>\n";
    return 2;
  }
  try {
    const std::string bytes = load(argv[first]);
    const int repeats = std::stoi(argv[first + 2]);
    Reduced last;
    for (int i = 0; i < repeats; ++i) {
      last = scan(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), argv[first + 1], bytes_sum);
    }
    std::cout << "rows=" << last.rows << " nulls=" << last.nulls << " acc=" << last.acc
              << "\n";
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << ex.what() << "\n";
    return 1;
  }
}
