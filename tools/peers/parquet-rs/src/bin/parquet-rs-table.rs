//! Writes a table that is in memory with arrow-rs's ArrowWriter, for the time and the memory of
//! a write alone.
//!
//!   parquet-rs-table SOURCE [OUT] [--codec NAME] [--level N] [--group-rows N] [--page-rows N] [--v2] [--alp]
//!
//! The whole source is read first. Without OUT the program ends there, so that its time can be
//! taken away from that of a write. With OUT it writes the table as one file with row groups of
//! up to 2^20 rows and the writer's own defaults otherwise, and prints the bytes of the file and
//! by how many KiB the write raised the peak memory of the process above the table. The checks
//! write files with smaller groups and pages, version 2 pages, and floating-point columns as ALP.

use std::env;
use std::fs::{self, File};

use arrow_array::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{BrotliLevel, Compression, Encoding, GzipLevel, Type, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};

extern "C" {
    fn malloc_trim(pad: usize) -> i32;
}

/// One figure of /proc/self/status, in KiB.
fn memory(name: &str) -> u64 {
    let text = fs::read_to_string("/proc/self/status").expect("/proc/self/status");
    let line = text.lines().find(|line| line.starts_with(name)).expect(name);
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// Gives unused memory back and starts the peak of the process anew. Returns what it holds now.
fn reset_peak() -> u64 {
    unsafe { malloc_trim(0) };
    fs::write("/proc/self/clear_refs", "5").expect("/proc/self/clear_refs");
    memory("VmRSS:")
}

fn codec(name: &str, level: Option<i32>) -> Result<Compression, Box<dyn std::error::Error>> {
    Ok(match name {
        "uncompressed" => Compression::UNCOMPRESSED,
        "snappy" => Compression::SNAPPY,
        "lz4_raw" => Compression::LZ4_RAW,
        "gzip" => Compression::GZIP(level.map_or(Ok(GzipLevel::default()), |n| GzipLevel::try_new(n as u32))?),
        "brotli" => Compression::BROTLI(level.map_or(Ok(BrotliLevel::default()), |n| BrotliLevel::try_new(n as u32))?),
        "zstd" => Compression::ZSTD(level.map_or(Ok(ZstdLevel::default()), ZstdLevel::try_new)?),
        _ => return Err(format!("no codec named {name}").into()),
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut paths = Vec::new();
    let (mut name, mut level) = (String::from("zstd"), None);
    let (mut group_rows, mut page_rows, mut version, mut alp) = (1 << 20, None, WriterVersion::PARQUET_1_0, false);
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--codec" => name = args.next().ok_or("--codec needs a name")?,
            "--level" => level = Some(args.next().ok_or("--level needs a number")?.parse()?),
            "--group-rows" => group_rows = args.next().ok_or("--group-rows needs a number")?.parse()?,
            "--page-rows" => page_rows = Some(args.next().ok_or("--page-rows needs a number")?.parse()?),
            "--v2" => version = WriterVersion::PARQUET_2_0,
            "--alp" => alp = true,
            _ => paths.push(arg),
        }
    }
    let source = paths.first().ok_or("usage: parquet-rs-table SOURCE [OUT] [--codec NAME] [--level N] [--group-rows N] [--page-rows N] [--v2] [--alp]")?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(source)?)?.with_batch_size(65_536);
    let (schema, columns) = (builder.schema().clone(), builder.parquet_schema().columns().to_vec());
    let table: Vec<RecordBatch> = builder.build()?.collect::<Result<_, _>>()?;
    let Some(out) = paths.get(1) else { return Ok(()) };

    let before = reset_peak();
    let mut properties = WriterProperties::builder().set_compression(codec(&name, level)?).set_max_row_group_row_count(Some(group_rows)).set_writer_version(version);
    if let Some(rows) = page_rows {
        properties = properties.set_data_page_row_count_limit(rows).set_write_batch_size(rows);
    }
    for column in columns.iter().filter(|column| alp && matches!(column.physical_type(), Type::FLOAT | Type::DOUBLE)) {
        properties = properties.set_column_dictionary_enabled(column.path().clone(), false).set_column_encoding(column.path().clone(), Encoding::ALP);
    }
    let mut writer = ArrowWriter::try_new(File::create(out)?, schema, Some(properties.build()))?;
    for batch in &table {
        writer.write(batch)?;
    }
    writer.close()?;
    println!("bytes={} added_kib={}", fs::metadata(out)?.len(), memory("VmHWM:").saturating_sub(before));
    Ok(())
}
