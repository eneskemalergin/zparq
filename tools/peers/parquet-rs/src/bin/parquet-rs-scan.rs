//! parquet-rs / arrow-rs reader for the Kikkon column-scan cases.
//!
//! Loads the file once, then decodes one projected column from those bytes
//! `repeats` times. Single-threaded. Prints the same reduction as the other
//! scanners. `--reduction bytes_sum_mod64` sums the bytes of a binary or
//! string column instead of its lengths.

use std::env;
use std::fs;
use std::process::ExitCode;

use arrow_array::cast::AsArray;
use arrow_array::Array;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;

/// The bytes of the valid values of a byte array, summed; or their lengths when `bytes_sum` is false.
fn byte_array_total<'a, I>(values: I, valid: impl Fn(usize) -> bool, len: usize, bytes_sum: bool) -> u64
where
    I: Fn(usize) -> &'a [u8],
{
    let mut total: u64 = 0;
    for i in 0..len {
        if !valid(i) {
            continue;
        }
        let value = values(i);
        if bytes_sum {
            for byte in value {
                total = total.wrapping_add(*byte as u64);
            }
        } else {
            total += value.len() as u64;
        }
    }
    total
}

fn reduction(column: &dyn Array, bytes_sum: bool) -> Result<u64, String> {
    if let Some(values) = column.as_primitive_opt::<arrow_array::types::Int64Type>() {
        let mut sum: i64 = 0;
        for i in 0..values.len() {
            if values.is_valid(i) {
                sum = sum.wrapping_add(values.value(i));
            }
        }
        return Ok(sum as u64);
    }
    if let Some(values) = column.as_boolean_opt() {
        let mut count: u64 = 0;
        for i in 0..values.len() {
            if values.is_valid(i) && values.value(i) {
                count += 1;
            }
        }
        return Ok(count);
    }
    if let Some(values) = column.as_string_opt::<i32>() {
        return Ok(byte_array_total(
            |i| values.value(i).as_bytes(),
            |i| values.is_valid(i),
            values.len(),
            bytes_sum,
        ));
    }
    if let Some(values) = column.as_string_opt::<i64>() {
        return Ok(byte_array_total(
            |i| values.value(i).as_bytes(),
            |i| values.is_valid(i),
            values.len(),
            bytes_sum,
        ));
    }
    if let Some(values) = column.as_binary_opt::<i32>() {
        return Ok(byte_array_total(|i| values.value(i), |i| values.is_valid(i), values.len(), bytes_sum));
    }
    if let Some(values) = column.as_binary_opt::<i64>() {
        return Ok(byte_array_total(|i| values.value(i), |i| values.is_valid(i), values.len(), bytes_sum));
    }
    Err(format!("unsupported arrow type {}", column.data_type()))
}

fn scan(payload: &Bytes, column: &str, bytes_sum: bool) -> Result<(i64, i64, u64), String> {
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(payload.clone()).map_err(|err| err.to_string())?;
    let schema = builder.schema().clone();
    let index = schema.index_of(column).map_err(|err| err.to_string())?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), [index]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(1024 * 1024)
        .build()
        .map_err(|err| err.to_string())?;

    let mut rows: i64 = 0;
    let mut nulls: i64 = 0;
    let mut acc: u64 = 0;
    for batch in reader {
        let batch = batch.map_err(|err| err.to_string())?;
        let col = batch.column(0);
        rows += col.len() as i64;
        nulls += col.null_count() as i64;
        if let Some(values) = col.as_primitive_opt::<arrow_array::types::Float64Type>() {
            for i in 0..values.len() {
                if values.is_valid(i) {
                    acc = acc.wrapping_add(values.value(i).to_bits());
                }
            }
        } else {
            acc = acc.wrapping_add(reduction(col.as_ref(), bytes_sum)?);
        }
    }
    Ok((rows, nulls, acc))
}

fn main() -> ExitCode {
    let mut args: Vec<String> = env::args().skip(1).collect();
    let mut bytes_sum = false;
    if args.len() >= 2 && args[0] == "--reduction" && args[1] == "bytes_sum_mod64" {
        bytes_sum = true;
        args.drain(0..2);
    }
    let [path, column, repeats] = match args.as_slice() {
        [path, column, repeats] => [path.clone(), column.clone(), repeats.clone()],
        _ => {
            eprintln!("usage: parquet_scan [--reduction bytes_sum_mod64] <file> <column> <repeats>");
            return ExitCode::from(2);
        }
    };
    let repeats: usize = repeats.parse().unwrap_or(1);

    let payload = match fs::read(&path) {
        Ok(bytes) => Bytes::from(bytes),
        Err(err) => {
            eprintln!("read {path}: {err}");
            return ExitCode::from(1);
        }
    };

    let mut last = (0i64, 0i64, 0u64);
    for _ in 0..repeats {
        match scan(&payload, &column, bytes_sum) {
            Ok(value) => last = value,
            Err(err) => {
                eprintln!("{err}");
                return ExitCode::from(1);
            }
        }
    }
    println!("rows={} nulls={} acc={}", last.0, last.1, last.2);
    ExitCode::SUCCESS
}
