// Reads selected primitive columns as owned Arrow batches or row-group records.
// --reduction bytes_sum_mod64 sums the bytes of a binary or string column;
// without it such a column sums its value lengths.

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <parquet/properties.h>
#include <algorithm>
#include <cstring>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>

// Integers sum their values, floats their bit patterns, booleans count the
// true values, and byte arrays sum their lengths or, with bytes_sum, their bytes.
static void reduce_array(const arrow::Array& array, bool bytes_sum, uint64_t& nulls, uint64_t& acc) {
  nulls += array.null_count();
  for (int64_t i = 0; i < array.length(); ++i) {
    if (array.IsNull(i)) continue;
    switch (array.type_id()) {
      case arrow::Type::INT16:
        acc += static_cast<uint64_t>(static_cast<int64_t>(static_cast<const arrow::Int16Array&>(array).Value(i)));
        break;
      case arrow::Type::UINT16:
        acc += static_cast<const arrow::UInt16Array&>(array).Value(i);
        break;
      case arrow::Type::INT32:
        acc += static_cast<uint64_t>(static_cast<int64_t>(static_cast<const arrow::Int32Array&>(array).Value(i)));
        break;
      case arrow::Type::INT64:
        acc += static_cast<uint64_t>(static_cast<const arrow::Int64Array&>(array).Value(i));
        break;
      case arrow::Type::DOUBLE: {
        const double value = static_cast<const arrow::DoubleArray&>(array).Value(i);
        uint64_t bits;
        std::memcpy(&bits, &value, sizeof bits);
        acc += bits;
        break;
      }
      case arrow::Type::BOOL:
        acc += static_cast<const arrow::BooleanArray&>(array).Value(i);
        break;
      case arrow::Type::STRING:
      case arrow::Type::BINARY: {
        const std::string_view view = static_cast<const arrow::BinaryArray&>(array).GetView(i);
        if (!bytes_sum) {
          acc += view.size();
          break;
        }
        for (const char c : view) acc += static_cast<unsigned char>(c);
        break;
      }
      default: throw std::runtime_error("unsupported type");
    }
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
