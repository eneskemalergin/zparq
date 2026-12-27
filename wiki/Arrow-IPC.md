# Arrow IPC

Arrow IPC is Arrow's format for sending arrays between processes and storing them in files. It writes the buffers of an array as they are in memory, so reading them back needs no decoding. A stream consists of the schema, dictionaries, and record batches, and is read from front to back, for example from a pipe or a socket. A file has the same content and ends with a footer that lists the position of every batch.

```mermaid
flowchart TB
    subgraph stream["Stream: read front to back"]
        direction LR
        s1["schema"] --> s2["dictionaries"] --> s3["batches"] --> s4["end marker"]
    end
    subgraph file["File: any batch through the footer"]
        direction LR
        f1["schema"] --> f2["dictionaries"] --> f3["batches"] --> f4["end marker<br/>and footer"]
    end
    stream ~~~ file
```

<p align="center"><sub><b>Figure 1.</b> The two formats. A file also begins and ends with the bytes <code>ARROW1</code>.</sub></p>

zparq writes both from struct arrays and C streams, and reads both into struct arrays ([Arrow exchange](Arrow-Exchange)).

## Writing

`ipc.StreamWriter` and `ipc.FileWriter` take the schema at `init`. This example converts `pruning.parquet` to an IPC file with Zstd compression:

```zig
var records = try zparq.RecordBatchReader.init(gpa, reader, .{ .max_rows = 1000 });
var stream = zparq.arrow.exportRecordStream(records) catch |err| {
    records.deinit();
    return err;
};
defer stream.release.?(&stream);
var schema: zparq.arrow.Schema = .{};
if (stream.get_schema.?(&stream, &schema) != 0) return error.OutOfMemory;
defer schema.release.?(&schema);
const file = try std.Io.Dir.cwd().createFile(init.io, path, .{});
defer file.close(init.io);
var buffer: [64 * 1024]u8 = undefined;
var sink = file.writerStreaming(init.io, &buffer);
var writer = try zparq.ipc.FileWriter.init(gpa, &sink.interface, &schema, .{ .compression = .zstd });
defer writer.deinit();
try writer.writeStream(&stream);
try writer.finish();
```

```console
$ ./zig-out/bin/examples ipc tests/data/pruning.parquet zig-out/pruning.arrow
$ python3 examples/read_ipc.py zig-out/pruning.arrow tests/data/pruning.parquet
batches: 3 rows: 3000
id: int64
key: int32
name: string
tags: list<element: int32>
  child 0, element: int32
same as the Parquet file: True
```

`examples/read_ipc.py` opens the file with PyArrow and compares it with the Parquet file.

- `writeArray(array)` writes one record batch. The struct itself must not have nulls, since the format has no place for them. `writeStream(stream)` writes all batches of a C stream.
- `finish()` writes the end marker, and the footer of a file. After an error, the writer cannot be used again, and its output is incomplete.
- `compression` is off by default. `.zstd` and `.lz4_frame` compress each buffer that gets smaller.
- Of a sliced array, only the slice is written. The exception is view arrays, whose data buffers are written whole.

## Reading

- `ipc.StreamReader.init(allocator, source)` reads a stream from a `*std.Io.Reader`. `arrowSchema()` returns the schema, and `nextArray()` each batch as a struct array, then `null` at the end.
- `ipc.FileReader.openBuffer(allocator, bytes)` does the same for a file in memory. It reads the batches in order.
- `ipc.exportStream(reader)` and `ipc.exportFileStream(file)` wrap either reader as an Arrow C stream.

zparq checks the structure of every message before it returns an array: lengths, offsets, null counts, views, and dictionary indices. Damaged input gives an error and no array. The values themselves are not checked, so a string can contain invalid UTF-8.

The arrays of a batch point into its message, whose memory is freed when you release the last of them ([Memory and limits](Memory-and-Limits#arrow-ipc)).

## Dictionaries

A stream can have a new dictionary for every batch, but the format allows a file only one dictionary per field. A `FileWriter` fails with `error.DictionaryReplacement` if a later batch has a different one.

With [`dictionary_fields`](Record-Batches#byte-arrays-as-dictionaries-or-views), a `RecordBatchReader` builds a new dictionary for each batch, so write those batches as a stream.

## Types

[Coverage](Coverage#arrow-formats) lists the types that IPC supports. Any other fails with `error.UnsupportedType`. The message format from before Arrow 0.15 is not supported, and fails with `error.InvalidStream`.
