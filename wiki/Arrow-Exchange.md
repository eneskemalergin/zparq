# Arrow exchange

The Arrow C Data interface is two C structs, an `ArrowArray` that points at buffers and an `ArrowSchema` that says what they hold, plus a release callback that the consumer calls when it is done. Any Arrow implementation can import such an array; zparq's validation suite has PyArrow and DuckDB read the ones zparq exports. zparq's `arrow` module defines the structs as `arrow.Array`, `arrow.Schema`, and `arrow.Stream`, and produces and consumes them.

## Out of a Parquet file

Three calls produce Arrow arrays from a reader. They differ in how much they hold at once.

| Call                       | Gives                       | Each call returns  |
| -------------------------- | --------------------------- | ------------------ |
| `stream.nextArray()`       | a struct array per batch    | one batch          |
| `arrow.exportRecordStream` | an Arrow C stream           | one batch          |
| `readRowGroup`             | one struct array            | a whole row group  |

**`nextArray()` and `nextArrow()`** return the next batch of a [`RecordBatchReader`](Record-Batches) as an owned struct array with one child per selected field; `nextArrow()` returns the schema with it and `arrowSchema()` the schema alone. Flat leaves whose values Arrow stores as Parquet does (booleans, byte arrays, and fixed-width values that need no conversion) are not copied: the array takes over the leaf's decoded window, and the stream continues in a fresh one. Other leaves are copied into the array.

**`arrow.exportRecordStream(records)`** wraps a `RecordBatchReader` as an Arrow C stream and takes ownership of it. Each `get_next` returns one owned struct array, `get_schema` the struct schema, and the end is an array whose `release` is null, which is distinct from an empty array. Calls on one stream must be serialized.

**`readRowGroup(allocator, &reader, group)`** builds a whole row group as one struct array, and `readRowGroupFields` builds only the top-level fields you list, in your order, decoding only their leaves. It is not incremental: the row group's leaves and the rebuilt arrays are all in memory at once. The group is read as one batch under a fixed budget of 1 GiB, and a larger group fails with `OutputTooLarge` rather than returning part of it; [Memory and limits](Memory-and-Limits#whole-row-groups) gives the budget. `readRowGroupFields` validates the schema annotations before it projects, including those of the fields it leaves out.

**`arrow.exportBatch(allocator, &batch, name)`** hands one flat spaced `ColumnChunk` over as an array without copying its payload. On success the batch is left empty; on failure it is unchanged.

## A whole row group

`readRowGroup` rebuilds standard structs, three-level lists, and maps, including null parents, empty containers, and nullable elements, and maps the logical types to Arrow layouts. `logical_types.parquet` holds one column of each, written by PyArrow; the example program prints the Arrow name and format string of each field:

```zig
var exported = try zparq.readRowGroup(gpa, &reader, 0);
defer exported.deinit();
const schema = exported.schema;
for (schema.children.?[0..@intCast(schema.n_children)]) |child| {
    // std.mem.span(child.name.?), std.mem.span(child.format.?)
}
```

```console
$ ./zig-out/bin/examples arrow logical_types.parquet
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

- Integers keep their width and sign: a Parquet INT32 annotated as an unsigned 8-bit integer leaves as `C`, not as a 32-bit value.
- A timestamp adjusted to UTC leaves with the zone `UTC` (`tsu:UTC`); one that is not has no zone (`tsn:`). A file's own zone name is not restored, and neither is arbitrary Arrow schema metadata.
- Decimals leave as Decimal128 and must fit its precision. FLOAT16 leaves as `e`. INT96 timestamps leave as nanoseconds and must fit an `i64`.
- An annotation zparq does not convert, and a list in one of the legacy two-level shapes, fail with a named error (`UnsupportedLogicalType`, `UnsupportedNesting`) instead of returning the raw values as if they were something else.

## Into zparq

- `arrow.importArray(allocator, &array, &schema)` copies a primitive array into a `ColumnChunk`: booleans (`b`), 32- and 64-bit integers, signed or unsigned (`i`, `I`, `l`, `L`), floats (`f`, `g`), binary and UTF-8 (`z`, `u`), binary and UTF-8 views (`vz`, `vu`), and fixed-size binary (`w:N`). A view's value is copied from its data buffer or from the view itself. Sliced and unaligned input is accepted. It does not take the producer's release responsibility, and the caller guarantees the pointers are readable for the call; metadata validation cannot prove that the pointers are safe. A null view slot is empty. Integers keep their bits; the `ColumnChunk` stores physical values, so an unsigned array comes back as the same bits in a signed type.
- Struct arrays, nested or flat, go into a Parquet file through `RecordWriter`; [Writing files](Writing-Files#from-arrow) lists the formats it takes and the Parquet types they become.

## Who frees what

An exported array and its schema release independently, in either order, and both stay valid after the reader and the stream are destroyed. The allocator given to the reader or the stream must outlive every array and schema they produced.

An array's descriptors and its copied buffers are one block; the windows it took over from the stream are separate and owned by the array. When an array is released, its block and windows go back to the stream, which reuses them for the next batch when they are large enough. The stream keeps at most one block and one window per selected leaf, within the decode budget its own windows leave; once the stream is destroyed, released storage is freed instead. A child moved out of an array stays alive when the parent's release callback is cleared at the move. A consumer that holds several arrays at once pays for each of them, outside the stream's limits.

## Where next

- [Arrow IPC](Arrow-IPC): the same arrays written to and read from Arrow streams and files.
- [Memory and limits](Memory-and-Limits): the budgets an exported batch counts against.
