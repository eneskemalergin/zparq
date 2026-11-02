//! parquet-rs / arrow-rs reader for the Kikkon column-scan cases.
//!
//! Loads the file once, then decodes one projected column from those bytes
//! `repeats` times. Single-threaded. Prints the same reduction as the other
//! scanners.

use std::env;
use std::fs;
use std::process::ExitCode;

use arrow_array::cast::AsArray;
use arrow_array::Array;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;

fn reduction(column: &dyn Array) -> Result<u64, String> {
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
        let mut total: u64 = 0;
        for i in 0..values.len() {
            if values.is_valid(i) {
                total += values.value(i).len() as u64;
            }
        }
        return Ok(total);
    }
    if let Some(values) = column.as_string_opt::<i64>() {
        let mut total: u64 = 0;
        for i in 0..values.len() {
            if values.is_valid(i) {
                total += values.value(i).len() as u64;
            }
        }
        return Ok(total);
    }
    Err(format!("unsupported arrow type {}", column.data_type()))
}

fn scan(payload: &Bytes, column: &str) -> Result<(i64, i64, u64), String> {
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
    let mut float_sum = 0.0f64;
    let mut saw_float = false;
    for batch in reader {
        let batch = batch.map_err(|err| err.to_string())?;
        let col = batch.column(0);
        rows += col.len() as i64;
        nulls += col.null_count() as i64;
        if let Some(values) = col.as_primitive_opt::<arrow_array::types::Float64Type>() {
            saw_float = true;
            for i in 0..values.len() {
                if values.is_valid(i) {
                    float_sum += values.value(i);
                }
            }
        } else {
            acc = acc.wrapping_add(reduction(col.as_ref())?);
        }
    }
    if saw_float {
        acc = float_sum.to_bits();
    }
    Ok((rows, nulls, acc))
}

fn main() -> ExitCode {
    let mut args = env::args();
    let _ = args.next();
    let Some(path) = args.next() else {
        eprintln!("usage: parquet_scan <file> <column> <repeats>");
        return ExitCode::from(2);
    };
    let Some(column) = args.next() else {
        eprintln!("usage: parquet_scan <file> <column> <repeats>");
        return ExitCode::from(2);
    };
    let repeats: usize = args
        .next()
        .unwrap_or_else(|| "1".to_string())
        .parse()
        .unwrap_or(1);

    let payload = match fs::read(&path) {
        Ok(bytes) => Bytes::from(bytes),
        Err(err) => {
            eprintln!("read {path}: {err}");
            return ExitCode::from(1);
        }
    };

    let mut last = (0i64, 0i64, 0u64);
    for _ in 0..repeats {
        match scan(&payload, &column) {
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
