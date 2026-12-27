# Arrow exchange

The Arrow C Data interface lets libraries share columns in memory without copying them. It consists of two C structs: an `ArrowArray` points to the buffers, and an `ArrowSchema` describes their types. The receiver calls a release callback when it is done. zparq defines them as `arrow.Array` and `arrow.Schema`, with `arrow.Stream` for a sequence of arrays, and can exchange them with any Arrow implementation.

## Out of a Parquet file

There are three ways to get Arrow arrays from a reader:

| Call                       | Gives            | Each call returns |
| -------------------------- | ---------------- | ----------------- |
| `stream.nextArray()`       | struct array     | one batch         |
| `arrow.exportRecordStream` | Arrow C stream   | one batch         |
| `readRowGroup`             | one struct array | a whole row group |

`nextArray()` returns the next batch of a [`RecordBatchReader`](Record-Batches) as a struct array with one child per selected field. `nextArrow()` returns the schema with it, and `arrowSchema()` only the schema. Most columns are not copied: the array takes over the buffers that zparq decoded them into. Only values that Arrow stores in another form, such as decimals, are converted into new buffers.

Release each array before you ask for the next one, if you can. The stream then reuses its memory:

```mermaid
sequenceDiagram
    participant C as Consumer
    participant S as RecordBatchReader
    C->>S: nextArray()
    S-->>C: array A, which owns its buffers
    C->>S: release(A)
    S->>S: keep the buffers
    C->>S: nextArray()
    S-->>C: array B, in the same buffers
```

<p align="center"><sub><b>Figure 1.</b> A released array gives its memory back to the stream, which decodes the next batch into it.</sub></p>

`arrow.exportRecordStream(records)` wraps a `RecordBatchReader` as an Arrow C stream and takes ownership of it. As the interface defines, `get_next` marks the end with an array whose `release` is null. Do not call one stream from several threads at the same time.

`readRowGroup(allocator, &reader, group)` returns a whole row group as one struct array, and `readRowGroupFields` only the top-level fields that you list. Both need memory for the whole row group, so prefer a stream for large files.

`arrow.exportBatch(allocator, &batch, name)` turns a single flat `ColumnChunk` into an array without copying it. The chunk is empty afterwards, or unchanged if the call fails.

## A whole row group

Each Parquet type becomes the matching Arrow type. `logical_types.parquet` has one column of each kind, and this example prints the Arrow format string that it gets:

```zig
var exported = try zparq.readRowGroup(gpa, reader, 0);
defer exported.deinit();
const schema = exported.schema;
try out.print("struct format={s} rows={d}\n", .{ std.mem.span(schema.format.?), exported.array.length });
for (schema.children.?[0..@intCast(schema.n_children)]) |child| {
    try out.print("  {s:<10} {s}\n", .{ std.mem.span(child.name.?), std.mem.span(child.format.?) });
}
```

```console
$ ./zig-out/bin/examples arrow tests/data/logical_types.parquet
struct format=+s rows=4
  i8         c
  u8         C
  i16        s
  u16        S
  u32        I
  u64        L
  date       tdD
  time_ms    ttm
  time_us    ttu
  time_ns    ttn
  timestamp  tsn:
  utc        tsu:UTC
  decimal    d:20,2
  half       e
```

- Integers keep their width and sign. An INT32 column annotated as an unsigned 8-bit integer becomes `C`.
- A timestamp that is adjusted to UTC gets the zone `UTC` (`tsu:UTC`), and any other has no zone (`tsn:`). Parquet does not store the original zone name.
- Decimals become Decimal128. INT96 timestamps become nanoseconds. A value that does not fit fails with an error.
- An annotation that has no Arrow type fails with `UnsupportedLogicalType`. [Coverage](Coverage#logical-types) lists them all.

## Into zparq

To write Arrow data to a Parquet file, pass struct arrays to a [`RecordWriter`](Writing-Files#from-arrow-recordwriter).

`arrow.importArray(allocator, &array, &schema)` copies a single array without children into a `ColumnChunk`. It accepts booleans (`b`), 32- and 64-bit integers (`i`, `I`, `l`, `L`), floats (`f`, `g`), strings and binary (`u`, `z`), their large (`U`, `Z`) and view forms (`vu`, `vz`), and fixed-size binary (`w:N`). You still have to release the array yourself. zparq checks lengths and offsets, but it cannot check that the pointers of an array are valid.

## Who frees what

- The receiver releases each array and each schema, in any order.
- Arrays stay valid after the reader and the stream are gone, but not after the allocator is.
- Each array that you keep has its own memory. When you release one, its memory goes back to the stream, or is freed if the stream no longer exists.
- As the interface allows, a child can be moved out of an array and released separately.

## Where next

- [Arrow IPC](Arrow-IPC): the same arrays written to and read from Arrow streams and files.
- [Memory and limits](Memory-and-Limits): what an exported batch holds.
