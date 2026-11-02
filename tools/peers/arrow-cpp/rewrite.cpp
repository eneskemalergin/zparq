// Apache Arrow C++ row-group read/write comparison with a file or counting sink.

#include <arrow/io/file.h>
#include <arrow/io/memory.h>
#include <arrow/table.h>
#include <arrow/record_batch.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include <algorithm>

static void check(const arrow::Status& status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}

int main(int argc, char** argv) {
  if (argc < 4) return 2;
  try {
    const bool batches = argc > 4 && std::string(argv[4]) == "--batches";
    if (batches && argc != 7) return 2;
    const int64_t batch_rows = batches ? std::stoll(argv[5]) : 0;
    const int64_t group_rows = batches ? std::stoll(argv[6]) : 0;
    if (batches && (batch_rows <= 0 || group_rows <= 0)) return 2;
    auto input = arrow::io::ReadableFile::Open(argv[1]).ValueOrDie();
    parquet::ReaderProperties read_properties;
    read_properties.set_page_checksum_verification(true);
    parquet::arrow::FileReaderBuilder builder;
    check(builder.Open(input, read_properties));
    auto reader = builder.Build().ValueOrDie();
    reader->set_use_threads(false);
    std::shared_ptr<arrow::Schema> schema;
    check(reader->GetSchema(&schema));
    std::vector<int> columns;
    if (argc > 4 && !batches) {
      std::vector<std::shared_ptr<arrow::Field>> fields;
      for (int i = 4; i < argc; ++i) {
        const int index = schema->GetFieldIndex(argv[i]);
        if (index < 0 || std::find(columns.begin(), columns.end(), index) != columns.end()) return 2;
        columns.push_back(index);
        fields.push_back(schema->field(index));
      }
      schema = arrow::schema(fields);
    }
    std::shared_ptr<arrow::io::OutputStream> sink;
    const bool discard = std::string(argv[2]) == "--discard";
    if (discard) sink = std::make_shared<arrow::io::MockOutputStream>();
    else sink = arrow::io::FileOutputStream::Open(argv[2]).ValueOrDie();
    const std::string codec = argv[3];
    if (codec != "gzip" && codec != "uncompressed") return 2;
    parquet::WriterProperties::Builder properties;
    properties.disable_dictionary()->disable_statistics()->enable_page_checksum()
        ->data_pagesize(1024 * 1024)->max_rows_per_page(8192)->write_batch_size(8192)
        ->compression(codec == "gzip" ? parquet::Compression::GZIP : parquet::Compression::UNCOMPRESSED);
    if (codec == "gzip") properties.compression_level(1);
    if (batches) properties.max_row_group_length(group_rows);
    auto writer = parquet::arrow::FileWriter::Open(*schema, arrow::default_memory_pool(), sink, properties.build()).ValueOrDie();
    int64_t rows = 0;
    bool started = false;
    for (int group = 0; group < reader->num_row_groups(); ++group) {
      auto table = (columns.empty() ? reader->ReadRowGroup(group) : reader->ReadRowGroup(group, columns)).ValueOrDie();
      if (table->num_rows()) {
        if (batches) {
          if (!started) {
            check(writer->NewBufferedRowGroup());
            started = true;
          }
          auto batch = table->CombineChunksToBatch().ValueOrDie();
          for (int64_t offset = 0; offset < batch->num_rows(); offset += batch_rows)
            check(writer->WriteRecordBatch(*batch->Slice(offset, batch_rows)));
        } else check(writer->WriteTable(*table, table->num_rows()));
      }
      rows += table->num_rows();
    }
    check(writer->Close());
    auto bytes = sink->Tell().ValueOrDie();
    check(sink->Close());
    if (discard) std::cout << "rows=" << rows << " bytes=" << bytes << '\n';
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
