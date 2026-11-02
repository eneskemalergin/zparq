//! Writes one JSON object per leaf column and row group with parquet-rs's
//! low-level column readers, in the shape `zarrow-dump` writes: present
//! physical values as hexadecimal bytes (little-endian numbers, booleans as
//! "0" or "1"), then the definition and repetition levels.
//!
//! Exit status 0: the footer was read; a column that fails carries an "error"
//! field. Exit status 1: the file was rejected before any column was read.
//! Exit status 2: usage error.

use std::env;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::process::ExitCode;

use parquet::column::reader::{ColumnReader, ColumnReaderImpl};
use parquet::data_type::{AsBytes, DataType};
use parquet::errors::Result;
use parquet::file::reader::{FileReader, SerializedFileReader};

const BATCH_RECORDS: usize = 4096;
const OUTPUT_BUFFER: usize = 1 << 20;

fn json_string(out: &mut impl Write, text: &str) -> io::Result<()> {
    out.write_all(b"\"")?;
    for c in text.chars() {
        match c {
            '"' => out.write_all(b"\\\"")?,
            '\\' => out.write_all(b"\\\\")?,
            c if (c as u32) < 0x20 => write!(out, "\\u{:04x}", c as u32)?,
            c => write!(out, "{c}")?,
        }
    }
    out.write_all(b"\"")
}

fn hex(out: &mut dyn Write, bytes: &[u8]) -> io::Result<()> {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    out.write_all(b"\"")?;
    for byte in bytes {
        out.write_all(&[DIGITS[(byte >> 4) as usize], DIGITS[(byte & 15) as usize]])?;
    }
    out.write_all(b"\"")
}

/// Levels are kept for the whole column (two bytes per entry); values are
/// written as they are decoded, one batch at a time.
struct Levels {
    rows: usize,
    definition: Vec<i16>,
    repetition: Vec<i16>,
}

fn stream_values<T: DataType>(
    reader: &mut ColumnReaderImpl<T>,
    max_def: i16,
    max_rep: i16,
    out: &mut impl Write,
    encode: impl Fn(&mut dyn Write, &T::T) -> io::Result<()>,
) -> Result<Levels> {
    let mut levels = Levels { rows: 0, definition: Vec::new(), repetition: Vec::new() };
    let mut first = true;
    let mut values = Vec::new();
    loop {
        values.clear();
        let (records, _, _) = reader.read_records(
            BATCH_RECORDS,
            if max_def > 0 { Some(&mut levels.definition) } else { None },
            if max_rep > 0 { Some(&mut levels.repetition) } else { None },
            &mut values,
        )?;
        if records == 0 && values.is_empty() {
            return Ok(levels);
        }
        levels.rows += records;
        for value in &values {
            if !first {
                out.write_all(b",")?;
            }
            first = false;
            encode(out, value)?;
        }
    }
}

fn stream_column(reader: ColumnReader, max_def: i16, max_rep: i16, out: &mut impl Write) -> Result<(u8, Levels)> {
    let bytes = |out: &mut dyn Write, v: &[u8]| hex(out, v);
    Ok(match reader {
        ColumnReader::BoolColumnReader(mut r) => (0, stream_values(&mut r, max_def, max_rep, out, |o, v| write!(o, "\"{}\"", u8::from(*v)))?),
        ColumnReader::Int32ColumnReader(mut r) => (1, stream_values(&mut r, max_def, max_rep, out, |o, v| bytes(o, &v.to_le_bytes()))?),
        ColumnReader::Int64ColumnReader(mut r) => (2, stream_values(&mut r, max_def, max_rep, out, |o, v| bytes(o, &v.to_le_bytes()))?),
        ColumnReader::Int96ColumnReader(mut r) => (3, stream_values(&mut r, max_def, max_rep, out, |o, v| {
            let mut buffer = [0u8; 12];
            for (i, word) in v.data().iter().enumerate() {
                buffer[i * 4..i * 4 + 4].copy_from_slice(&word.to_le_bytes());
            }
            bytes(o, &buffer)
        })?),
        ColumnReader::FloatColumnReader(mut r) => (4, stream_values(&mut r, max_def, max_rep, out, |o, v| bytes(o, &v.to_bits().to_le_bytes()))?),
        ColumnReader::DoubleColumnReader(mut r) => (5, stream_values(&mut r, max_def, max_rep, out, |o, v| bytes(o, &v.to_bits().to_le_bytes()))?),
        ColumnReader::ByteArrayColumnReader(mut r) => (6, stream_values(&mut r, max_def, max_rep, out, |o, v| bytes(o, v.as_bytes()))?),
        ColumnReader::FixedLenByteArrayColumnReader(mut r) => (7, stream_values(&mut r, max_def, max_rep, out, |o, v| bytes(o, v.as_bytes()))?),
    })
}

fn write_levels(out: &mut impl Write, name: &str, levels: &[i16]) -> io::Result<()> {
    write!(out, ",\"{name}\":[")?;
    for (i, level) in levels.iter().enumerate() {
        if i > 0 {
            out.write_all(b",")?;
        }
        write!(out, "{level}")?;
    }
    out.write_all(b"]")
}

fn dump(path: &str, out: &mut impl Write) -> std::result::Result<(), String> {
    let text = |e: io::Error| e.to_string();
    let file = File::open(path).map_err(|e| e.to_string())?;
    let reader = SerializedFileReader::new(file).map_err(|e| e.to_string())?;
    let metadata = reader.metadata();
    let schema = metadata.file_metadata().schema_descr();
    for group in 0..metadata.num_row_groups() {
        let row_group = reader.get_row_group(group).map_err(|e| e.to_string())?;
        for index in 0..row_group.num_columns() {
            let descr = schema.column(index);
            let (max_def, max_rep) = (descr.max_def_level(), descr.max_rep_level());
            write!(out, "{{\"group\":{group},\"column\":{index},\"path\":[").map_err(text)?;
            for (i, part) in descr.path().parts().iter().enumerate() {
                if i > 0 {
                    out.write_all(b",").map_err(text)?;
                }
                json_string(out, part).map_err(text)?;
            }
            out.write_all(b"]").map_err(text)?;
            let column_reader = match row_group.get_column_reader(index) {
                Ok(column_reader) => column_reader,
                Err(error) => {
                    out.write_all(b",\"error\":").map_err(text)?;
                    json_string(out, &error.to_string()).map_err(text)?;
                    out.write_all(b"}\n").map_err(text)?;
                    continue;
                }
            };
            write!(out, ",\"max_definition_level\":{max_def},\"max_repetition_level\":{max_rep},\"values\":[").map_err(text)?;
            // A failure after some values were written still closes the object;
            // the comparator treats any column with an "error" field as refused.
            match stream_column(column_reader, max_def, max_rep, out) {
                Ok((physical, levels)) => {
                    write!(out, "],\"physical\":{physical},\"rows\":{}", levels.rows).map_err(text)?;
                    write_levels(out, "definition_levels", &levels.definition).map_err(text)?;
                    write_levels(out, "repetition_levels", &levels.repetition).map_err(text)?;
                    out.write_all(b"}\n").map_err(text)?;
                }
                Err(error) => {
                    out.write_all(b"],\"error\":").map_err(text)?;
                    json_string(out, &error.to_string()).map_err(text)?;
                    out.write_all(b"}\n").map_err(text)?;
                }
            }
        }
    }
    out.flush().map_err(text)
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("usage: parquet-rs-dump FILE");
        return ExitCode::from(2);
    }
    let stdout = io::stdout();
    let mut out = BufWriter::with_capacity(OUTPUT_BUFFER, stdout.lock());
    match dump(&args[1], &mut out) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = out.flush();
            eprintln!("error: {error}");
            ExitCode::from(1)
        }
    }
}
