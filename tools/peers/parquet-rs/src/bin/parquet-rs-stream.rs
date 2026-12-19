//! Streams the columns of a Parquet file as Arrow batches of 65,536 rows through
//! arrow-rs's ParquetRecordBatchReader, and reads every byte of every buffer of
//! every batch. With --digest it prints the per-column digests of the real-data
//! check (the lines of stream_common.py), the bytes that zparq-stream's
//! --digest output also prints.
//!
//!   parquet-rs-stream [--digest] [--columns A,B,...] [--rows A:B,C:D,...] FILE
//!
//! With --rows, only the rows at these ranges of the whole file are read, by the page index.
//!
//! Flat columns only. Single-threaded: the reader has no thread pool.

use std::env;
use std::fs::File;
use std::process::ExitCode;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch, RecordBatchReader};
use arrow_schema::DataType;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;
use sha2::{Digest, Sha256};

const BATCH_ROWS: usize = 65_536;

#[derive(Default)]
struct FieldDigest {
    rows: u64,
    nulls: u64,
    validity: Sha256,
    lengths: Sha256,
    values: Sha256,
}

fn push_bytes(lengths: &mut Vec<u8>, values: &mut Vec<u8>, bytes: &[u8]) {
    lengths.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    values.extend_from_slice(bytes);
}

impl FieldDigest {
    fn add(&mut self, column: &dyn Array) -> Result<(), String> {
        let len = column.len();
        self.rows += len as u64;
        self.nulls += column.null_count() as u64;
        let validity: Vec<u8> = (0..len).map(|i| column.is_valid(i) as u8).collect();
        self.validity.update(&validity);

        let mut lengths = Vec::new();
        let mut values = Vec::new();
        match column.data_type() {
            DataType::Boolean => {
                let array = column.as_boolean();
                for i in (0..len).filter(|&i| array.is_valid(i)) {
                    values.push(array.value(i) as u8);
                }
            }
            DataType::Utf8 => {
                let array = column.as_string::<i32>();
                for i in (0..len).filter(|&i| array.is_valid(i)) {
                    push_bytes(&mut lengths, &mut values, array.value(i).as_bytes());
                }
            }
            DataType::LargeUtf8 => {
                let array = column.as_string::<i64>();
                for i in (0..len).filter(|&i| array.is_valid(i)) {
                    push_bytes(&mut lengths, &mut values, array.value(i).as_bytes());
                }
            }
            DataType::Binary => {
                let array = column.as_binary::<i32>();
                for i in (0..len).filter(|&i| array.is_valid(i)) {
                    push_bytes(&mut lengths, &mut values, array.value(i));
                }
            }
            DataType::LargeBinary => {
                let array = column.as_binary::<i64>();
                for i in (0..len).filter(|&i| array.is_valid(i)) {
                    push_bytes(&mut lengths, &mut values, array.value(i));
                }
            }
            other => {
                let width = other
                    .primitive_width()
                    .ok_or_else(|| format!("unsupported type {other}"))?;
                let data = column.to_data();
                let bytes = data.buffers()[0].as_slice();
                let offset = data.offset();
                for i in (0..len).filter(|&i| column.is_valid(i)) {
                    let start = (offset + i) * width;
                    values.extend_from_slice(&bytes[start..start + width]);
                }
            }
        }
        self.lengths.update(&lengths);
        self.values.update(&values);
        Ok(())
    }
}

fn xor_bytes(bytes: &[u8]) -> u64 {
    let mut acc = 0u64;
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        acc ^= u64::from_le_bytes(chunk.try_into().expect("eight bytes"));
    }
    for &byte in chunks.remainder() {
        acc ^= byte as u64;
    }
    acc
}

/// Reads every byte of every buffer of the batch, as a consumer does.
fn touch(batch: &RecordBatch) -> u64 {
    let mut acc = 0u64;
    for column in batch.columns() {
        let data = column.to_data();
        for buffer in data.buffers() {
            acc ^= xor_bytes(buffer.as_slice());
        }
        if let Some(nulls) = data.nulls() {
            acc ^= xor_bytes(nulls.buffer().as_slice());
        }
    }
    acc
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn run(args: Vec<String>) -> Result<(), String> {
    const USAGE: &str = "usage: parquet-rs-stream [--digest] [--columns A,B] [--rows A:B,C:D] FILE";
    let mut digest = false;
    let mut columns: Option<String> = None;
    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut path: Option<String> = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--digest" => digest = true,
            "--columns" => columns = Some(args.next().ok_or(USAGE)?),
            "--rows" => {
                for part in args.next().ok_or(USAGE)?.split(',') {
                    let (first, end) = part.split_once(':').ok_or(USAGE)?;
                    ranges.push(first.parse().map_err(|_| USAGE)?..end.parse().map_err(|_| USAGE)?);
                }
            }
            _ => path = Some(arg),
        }
    }
    let path = path.ok_or(USAGE)?;

    let file = File::open(&path).map_err(|err| err.to_string())?;
    let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::from(!ranges.is_empty()));
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).map_err(|err| err.to_string())?;
    let builder = if ranges.is_empty() {
        builder
    } else {
        let total = builder.metadata().file_metadata().num_rows() as usize;
        builder.with_row_selection(RowSelection::from_consecutive_ranges(ranges.into_iter(), total))
    };
    let builder = match columns {
        None => builder,
        Some(names) => {
            let wanted: Vec<&str> = names.split(',').filter(|name| !name.is_empty()).collect();
            let file_schema = builder.schema().clone();
            let indices: Vec<usize> = file_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, field)| wanted.contains(&field.name().as_str()))
                .map(|(index, _)| index)
                .collect();
            if indices.len() != wanted.len() || indices.is_empty() {
                return Err(format!("unknown or empty column selection: {names}"));
            }
            let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
            builder.with_projection(mask)
        }
    };
    let reader = builder
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|err| err.to_string())?;
    let out_schema = reader.schema().clone();

    let mut fields: Vec<FieldDigest> = out_schema.fields().iter().map(|_| FieldDigest::default()).collect();
    let (mut rows, mut batches, mut acc) = (0u64, 0u64, 0u64);
    for batch in reader {
        let batch = batch.map_err(|err| err.to_string())?;
        rows += batch.num_rows() as u64;
        batches += 1;
        if digest {
            for (field, column) in fields.iter_mut().zip(batch.columns()) {
                field.add(column.as_ref())?;
            }
        } else {
            acc ^= touch(&batch);
        }
    }

    println!("pass rows={rows} batches={batches}");
    if !digest {
        println!("sum={acc:x}");
        return Ok(());
    }
    for (index, (field, name)) in fields.into_iter().zip(out_schema.fields()).enumerate() {
        let FieldDigest { rows: count, nulls, validity, lengths, values } = field;
        println!(
            "FIELD {index} {} {count} {nulls} {} {} {}",
            name.name(),
            hex(validity.finalize().as_slice()),
            hex(lengths.finalize().as_slice()),
            hex(values.finalize().as_slice()),
        );
    }
    Ok(())
}

fn main() -> ExitCode {
    match run(env::args().skip(1).collect()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}
