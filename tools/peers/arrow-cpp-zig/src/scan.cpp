// C ABI in front of Apache libparquet 25.0.1. The Zig binary calls this.
// Same column reader and reduction as bench/cpp/scan.cpp.

#include <cstdint>
#include <cstring>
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

Reduced scan(const uint8_t* data, size_t len, const std::string& column) {
  auto buffer = arrow::Buffer::Wrap(data, static_cast<int64_t>(len));
  auto source = std::make_shared<arrow::io::BufferReader>(buffer);
  auto reader = parquet::ParquetFileReader::Open(source);
  const int index = column_index(*reader->metadata(), column);

  Reduced out;
  double float_sum = 0;
  bool saw_float = false;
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
        saw_float = true;
        read_batch<parquet::DoubleType>(
            static_cast<parquet::TypedColumnReader<parquet::DoubleType>*>(column_reader.get()),
            max_def,
            [&float_sum](double value, Reduced&) { float_sum += value; },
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
            [](const parquet::ByteArray& value, Reduced& reduced) {
              reduced.acc += value.len;
            },
            out);
        break;
      default:
        throw std::runtime_error("unsupported physical type " +
                                 parquet::TypeToString(descr->physical_type()));
    }
  }
  if (saw_float) std::memcpy(&out.acc, &float_sum, sizeof(out.acc));
  return out;
}

}  // namespace

extern "C" int zp_scan_memory(const uint8_t* data, size_t len, const char* column,
                              int64_t* rows, int64_t* nulls, uint64_t* acc) {
  try {
    const Reduced reduced = scan(data, len, column);
    *rows = reduced.rows;
    *nulls = reduced.nulls;
    *acc = reduced.acc;
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << ex.what() << "\n";
    return 1;
  }
}
