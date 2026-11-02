// Reads selected primitive columns as owned Arrow batches or row-group records.

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <parquet/properties.h>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <sstream>
#include <algorithm>

static void reduce_array(const arrow::Array& array, uint64_t& nulls, uint64_t& acc, double& sum) {
  nulls += array.null_count();
  for (int64_t i = 0; i < array.length(); ++i) {
    if (array.IsNull(i)) continue;
    switch (array.type_id()) {
      case arrow::Type::INT64:
        acc += static_cast<uint64_t>(static_cast<const arrow::Int64Array&>(array).Value(i));
        break;
      case arrow::Type::DOUBLE:
        sum += static_cast<const arrow::DoubleArray&>(array).Value(i);
        break;
      case arrow::Type::BOOL:
        acc += static_cast<const arrow::BooleanArray&>(array).Value(i);
        break;
      case arrow::Type::STRING:
      case arrow::Type::BINARY:
        acc += static_cast<const arrow::BinaryArray&>(array).value_length(i);
        break;
      default: throw std::runtime_error("unsupported type");
    }
  }
}

int main(int argc, char** argv) {
  if (argc != 4 && argc != 5) return 2;
  const bool prefix = argc == 5 && std::string(argv[1]) == "--records";
  const bool records = argc == 5 && (prefix || std::string(argv[4]) == "records");
  if (argc == 5 && !records) return 2;
  if (prefix) { --argc; ++argv; }
  try {
    auto input = arrow::io::ReadableFile::Open(argv[1]).ValueOrDie();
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
    std::istringstream names(argv[2]);
    std::string name;
    bool has_float = false;
    while (std::getline(names, name, records ? ',' : '\0')) {
      const int index = schema->GetFieldIndex(name);
      if (index < 0 || std::find(columns.begin(), columns.end(), index) != columns.end()) return 2;
      columns.push_back(index);
      has_float = has_float || schema->field(index)->type()->id() == arrow::Type::DOUBLE;
    }
    if (columns.empty()) return 2;
    const int column = columns[0];
    uint64_t rows = 0, nulls = 0, acc = 0;
    for (int repeat = 0; repeat < std::stoi(argv[3]); ++repeat) {
      rows = nulls = acc = 0;
      double sum = 0;
      for (int group = 0; group < reader->num_row_groups(); ++group) {
        if (records) {
          auto table = reader->ReadRowGroup(group, columns).ValueOrDie();
          auto batch = table->CombineChunksToBatch().ValueOrDie();
          rows += batch->num_rows();
          for (const auto& array : batch->columns()) reduce_array(*array, nulls, acc, sum);
          continue;
        }
        auto batches = reader->GetRecordBatchReader({group}, {column}).ValueOrDie();
        while (true) {
          auto batch = batches->Next().ValueOrDie();
          if (!batch) break;
          const auto& array = batch->column(0);
          rows += array->length();
          reduce_array(*array, nulls, acc, sum);
        }
      }
      if (has_float) {
        uint64_t value;
        std::memcpy(&value, &sum, sizeof(value));
        acc += value;
      }
    }
    std::cout << "rows=" << rows << " nulls=" << nulls << " acc=" << acc << '\n';
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
