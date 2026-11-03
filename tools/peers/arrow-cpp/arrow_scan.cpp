// Reads selected primitive columns as owned Arrow batches or row-group records.
// --reduction bytes_sum_mod64 sums the bytes of a binary or string column;
// without it such a column sums its value lengths.

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <parquet/properties.h>
#include <algorithm>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>

#include "reduction.h"

// Reduces the non-null values of one typed array in a loop of its own.
template <typename ArrayType, typename Reduce>
static void reduce_typed(const arrow::Array& array, Reduce reduce, uint64_t& acc) {
  const auto& typed = static_cast<const ArrayType&>(array);
  for (int64_t i = 0; i < typed.length(); ++i) {
    if (!typed.IsNull(i)) acc += reduce(typed.Value(i));
  }
}

// Each type reduces as reduction.h defines: integers, bit patterns of doubles,
// true booleans, and byte-array lengths or, with bytes_sum, bytes.
static void reduce_array(const arrow::Array& array, bool bytes_sum, uint64_t& nulls, uint64_t& acc) {
  nulls += array.null_count();
  switch (array.type_id()) {
    case arrow::Type::INT16:
      reduce_typed<arrow::Int16Array>(array, [](int16_t v) { return reduction::of_int(v); }, acc);
      break;
    case arrow::Type::UINT16:
      reduce_typed<arrow::UInt16Array>(array, [](uint16_t v) { return static_cast<uint64_t>(v); }, acc);
      break;
    case arrow::Type::INT32:
      reduce_typed<arrow::Int32Array>(array, [](int32_t v) { return reduction::of_int(v); }, acc);
      break;
    case arrow::Type::INT64:
      reduce_typed<arrow::Int64Array>(array, [](int64_t v) { return reduction::of_int(v); }, acc);
      break;
    case arrow::Type::DOUBLE:
      reduce_typed<arrow::DoubleArray>(array, [](double v) { return reduction::of_double(v); }, acc);
      break;
    case arrow::Type::BOOL:
      reduce_typed<arrow::BooleanArray>(array, [](bool v) { return static_cast<uint64_t>(v); }, acc);
      break;
    case arrow::Type::STRING:
    case arrow::Type::BINARY:
      reduce_typed<arrow::BinaryArray>(
          array, [bytes_sum](std::string_view v) { return reduction::of_bytes(v, bytes_sum); }, acc);
      break;
    default:
      // Only a non-null value of an unsupported type is an error.
      if (array.null_count() < array.length()) throw std::runtime_error("unsupported type");
  }
}

int main(int argc, char** argv) {
  // Leading options: --records reads the top-level fields of each row group as one record;
  // --reduction bytes_sum_mod64 sums the bytes of byte-array values.
  bool records = false;
  bool bytes_sum = false;
  int arg = 1;
  while (arg < argc && std::string(argv[arg]).rfind("--", 0) == 0) {
    const std::string flag = argv[arg];
    if (flag == "--records") {
      records = true;
    } else if (flag == "--reduction" && arg + 1 < argc && std::string(argv[arg + 1]) == "bytes_sum_mod64") {
      bytes_sum = true;
      ++arg;
    } else {
      return 2;
    }
    ++arg;
  }
  if (argc - arg != 3) return 2;
  try {
    auto input = arrow::io::ReadableFile::Open(argv[arg]).ValueOrDie();
    parquet::ReaderProperties properties;
    properties.set_page_checksum_verification(true);
    parquet::arrow::FileReaderBuilder builder;
    if (!builder.Open(input, properties).ok()) return 1;
    auto reader = builder.Build().ValueOrDie();
    reader->set_use_threads(false);
    reader->set_batch_size(65536);
    std::shared_ptr<arrow::Schema> schema;
    if (!reader->GetSchema(&schema).ok()) return 1;
    std::vector<int> columns;
    std::istringstream names(argv[arg + 1]);
    std::string name;
    while (std::getline(names, name, records ? ',' : '\0')) {
      const int index = schema->GetFieldIndex(name);
      if (index < 0 || std::find(columns.begin(), columns.end(), index) != columns.end()) return 2;
      columns.push_back(index);
    }
    if (columns.empty()) return 2;
    const int column = columns[0];
    uint64_t rows = 0, nulls = 0, acc = 0;
    for (int repeat = 0; repeat < std::stoi(argv[arg + 2]); ++repeat) {
      rows = nulls = acc = 0;
      for (int group = 0; group < reader->num_row_groups(); ++group) {
        if (records) {
          auto table = reader->ReadRowGroup(group, columns).ValueOrDie();
          auto batch = table->CombineChunksToBatch().ValueOrDie();
          rows += batch->num_rows();
          for (const auto& array : batch->columns()) reduce_array(*array, false, nulls, acc);
          continue;
        }
        auto batches = reader->GetRecordBatchReader({group}, {column}).ValueOrDie();
        while (true) {
          auto batch = batches->Next().ValueOrDie();
          if (!batch) break;
          const auto& array = batch->column(0);
          rows += array->length();
          reduce_array(*array, bytes_sum, nulls, acc);
        }
      }
    }
    std::cout << "rows=" << rows << " nulls=" << nulls << " acc=" << acc << '\n';
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
