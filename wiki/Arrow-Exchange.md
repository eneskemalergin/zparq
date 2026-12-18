# Arrow exchange

zparq hands its columns to Arrow code without copying them where the layout allows. The Arrow C Data interface is two C structs: an `ArrowArray` that points at buffers, and an `ArrowSchema` that says what they hold. The consumer calls a release callback when it is done. Any Arrow implementation can import them; zparq's validation suite has PyArrow and DuckDB read the arrays it exports. The `arrow` module defines `arrow.Array`, `arrow.Schema`, and `arrow.Stream`.

## Out of a Parquet file

Three calls produce Arrow arrays from a reader. They differ in how much they hold at once.

| Call                       | Gives            | Each call returns |
| -------------------------- | ---------------- | ----------------- |
| `stream.nextArray()`       | struct array     | one batch         |
| `arrow.exportRecordStream` | Arrow C stream   | one batch         |
| `readRowGroup`             | one struct array | a whole row group |

`nextArray()` and `nextArrow()` return the next batch of a [`RecordBatchReader`](Record-Batches) as an owned struct array, with one child per selected field. `nextArrow()` returns the schema with it, and `arrowSchema()` returns the schema alone. A leaf whose values Arrow stores as Parquet does (booleans, byte arrays, and fixed-width values that need no conversion) is not copied, whether it is flat or inside a list: the array takes over the leaf's decoded window, and the next batch decodes into released storage, or into a new window when none was released. Values that need a conversion are written into the array.

```mermaid
sequenceDiagram
    participant C as Consumer
    participant S as RecordBatchReader
    C->>S: nextArray()
    S-->>C: array A, owning its block and windows
    C->>S: release(A)
    S->>S: keep the block and windows
    C->>S: nextArray()
    S-->>C: array B, reusing storage that fits
```

<p align="center"><sub><b>Figure 1.</b> Releasing an array returns its storage to the stream. The stream reuses it for the next batch while it is large enough.</sub></p>

`arrow.exportRecordStream(records)` wraps a `RecordBatchReader` as an Arrow C stream and takes ownership of it. Each `get_next` returns one owned struct array, and `get_schema` returns the struct schema. The end of the stream is an array whose `release` is null, which is distinct from an empty array. Calls on one stream must be serialized.

`readRowGroup(allocator, &reader, group)` builds a whole row group as one struct array. `readRowGroupFields` builds only the top-level fields you list, in your order, and decodes only their leaves. Neither is incremental: the row group's leaves and the rebuilt arrays are in memory at once. A group larger than the fixed 1 GiB budget fails rather than returning part of it ([Memory and limits](Memory-and-Limits#whole-row-groups)). `readRowGroupFields` validates the schema annotations before it projects, including those of the fields it leaves out.

`arrow.exportBatch(allocator, &batch, name)` hands one flat spaced `ColumnChunk` over as an array without copying its payload. On success the batch is left empty; on failure it is unchanged.

## A whole row group

`readRowGroup` rebuilds standard structs, three-level lists, and maps, including null parents, empty containers, and nullable elements, and maps the logical types to Arrow layouts. `logical_types.parquet` holds one column of each, written by PyArrow. The example program prints the Arrow name and format string of each field:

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

- Integers keep their width and sign. A Parquet INT32 annotated as an unsigned 8-bit integer leaves as `C`, not as a 32-bit value.
- A timestamp adjusted to UTC leaves with the zone `UTC` (`tsu:UTC`). One that is not adjusted has no zone (`tsn:`). A file's own zone name is not restored, and neither is arbitrary Arrow schema metadata.
- Decimals leave as Decimal128 and must fit its precision. FLOAT16 leaves as `e`. INT96 timestamps leave as nanoseconds and must fit an `i64`.
- A LIST or a MAP without a repeated field fails with `UnsupportedNesting`, and an annotation with no Arrow conversion fails with `UnsupportedLogicalType`. Neither returns raw values as if they were something else. [Coverage](Coverage#logical-types) lists which annotations convert; the ones it marks as physical are read as their physical type.

## Into zparq

`arrow.importArray(allocator, &array, &schema)` copies a primitive array into a `ColumnChunk`. It accepts booleans (`b`), 32- and 64-bit integers, signed or unsigned (`i`, `I`, `l`, `L`), floats (`f`, `g`), binary and UTF-8, and their large forms (`z`, `u`, `Z`, `U`), binary and UTF-8 views (`vz`, `vu`), and fixed-size binary (`w:N`). Sliced and unaligned input is accepted. Integers keep their bits, so an unsigned array comes back as the same bits in a signed type. A null slot is empty.

`importArray` does not take the producer's release responsibility. It borrows the buffers for the call, and the caller guarantees the pointers are readable. Metadata validation cannot prove that they are. Struct arrays go into a Parquet file through `RecordWriter`, as [Writing files](Writing-Files#from-arrow-recordwriter) describes.

## Who frees what

An exported array and its schema release independently, in either order. Both stay valid after the reader and the stream are destroyed. The allocator given to the reader or the stream must outlive every array and schema they produced.

An array's descriptors and its copied buffers are one block. The windows it took over from the stream are separate, and the array owns them. When an array is released, its block and windows go back to the stream, which reuses them for the next batch when they are large enough. The stream keeps at most one block and one window per selected leaf, within the decode budget its own windows leave. Once the stream is destroyed, released storage is freed instead. A child moved out of an array stays alive when the parent's release callback is cleared at the move. A consumer that holds several arrays at once pays for each of them, outside the stream's limits.

## Where next

- [Arrow IPC](Arrow-IPC): the same arrays written to and read from Arrow streams and files.
- [Memory and limits](Memory-and-Limits): the budgets an exported batch counts against.
