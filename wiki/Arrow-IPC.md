# Arrow IPC

Arrow IPC is Arrow's own wire and file format. It frames the buffers an Arrow array holds in memory as messages, so a reader maps them back into arrays without decoding any values. A stream is a schema message, then dictionaries and record batches, then an end marker, read front to back from a pipe or a socket. A file holds the same messages between magic bytes, and ends with a footer that lists every batch, so a reader can find any batch without reading the ones before it.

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

<p align="center"><sub><b>Figure 1.</b> The messages of each format. A file also begins and ends with the magic bytes <code>ARROW1</code>. A stream has no index; the footer gives the position of every batch.</sub></p>

zparq writes both from the struct arrays and C streams of [Arrow exchange](Arrow-Exchange), and reads both back as the same kind of arrays.

## Writing

`ipc.StreamWriter` and `ipc.FileWriter` take a schema at `init` and write it at once. The example program turns every batch of `pruning.parquet` into an IPC file with Zstd-compressed buffers:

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

`examples/read_ipc.py` opens the file with PyArrow 25.0.1, prints its batch count, row count, and schema, and compares the table with PyArrow's reading of `pruning.parquet`. There is one batch per row group, because `max_rows` is 1000 and a batch never spans two row groups.

- `writeArray(array)` writes one record batch and borrows the array for the call. A root struct with nulls fails with `error.InvalidArray`, because an IPC record batch has no validity for its rows. `writeStream(stream)` writes every batch of a C stream and releases each array after writing it.
- `finish()` writes the end marker (and, for a file, the footer) and flushes. `deinit()` only frees. A writer that fails stays failed, and its output has no end marker or footer.
- `compression` (default `null`) compresses each buffer: `.zstd` as one Zstandard frame at level 1, `.lz4_frame` as one LZ4 frame. A buffer that does not shrink is stored as it is.
- A sliced array is written as its values, with bitmaps and offsets rebased. View arrays are the exception: their data buffers are written whole, as the producer holds them.

## Reading

- `ipc.StreamReader.init(allocator, source, options)` reads a stream from a `*std.Io.Reader` you keep. `arrowSchema()` returns the schema. `nextArray()` returns each batch as an owned struct array, and `null` at the end.
- `ipc.FileReader.openBuffer(allocator, bytes, options)` reads a file held in memory. It checks the magic and the footer first, then reads the messages in order. Nothing may follow the last message but the end marker.
- `ipc.exportStream(reader)` and `ipc.exportFileStream(file)` wrap either reader as an Arrow C stream, with the lifetimes of `arrow.exportRecordStream`.

Every message is checked before its arrays are returned: flatbuffer offsets and tables against the metadata, buffer extents against the body, offsets for order and for their end against the data they index, null counts against the validity bitmap, view references against their data buffers, and dictionary indices against the dictionary. A violation is a named error, and no part of the batch is returned. Values are passed on as they are stored: text is not checked for UTF-8, nor a decimal against its precision or a time against the length of a day.

Each message body is one allocation. The arrays of a batch point into it, and it is freed when the last of them is released. The limits on a message's metadata and body are in [Memory and limits](Memory-and-Limits#arrow-ipc).

## Dictionaries

A dictionary-encoded field carries its dictionary in a separate message.

- The stream writer sends a dictionary before each record batch that uses one. The stream reader keeps one dictionary per dictionary id, replaces it when a new one arrives, and shares it among the batches that use it.
- A file holds one dictionary per field, as the format requires. The file writer writes a field's first dictionary and nothing for a later batch whose dictionary is equal. It fails with `error.DictionaryReplacement` for a later batch whose dictionary differs.

A `RecordBatchReader` with [`dictionary_fields`](Record-Batches#byte-arrays-as-dictionaries-or-views) builds each batch's dictionary from that batch's rows, so its batches usually differ and need the stream format.

## Types

Which Arrow types IPC writes and reads, and which it refuses with `error.UnsupportedType`, are in the Arrow table of [Coverage](Coverage#arrow-formats). A message without the continuation marker, the layout Arrow used before format 0.15, is refused with `error.InvalidStream`.
