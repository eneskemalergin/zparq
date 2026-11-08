# zarrow

zarrow is a Zig library that reads and writes Apache Parquet files and hands their columns to anything that speaks Arrow. It runs in the caller's thread, allocates through the caller's allocator (the codec libraries keep their own small state), and reads from the buffer or open file the caller gives it; it opens nothing and starts no threads of its own.

```mermaid
flowchart TB
    F[(file.parquet)] ==> R[Reader]
    R --> C[whole columns<br/>and cursors]
    R ==> S[RecordBatchReader]
    S ==> A[Arrow C Data<br/>arrays, C stream]
    A <--> I[(Arrow IPC<br/>stream or file)]
    A ==> W[RecordWriter]
    V[column views] --> P[Writer]
    W ==> O[(file.parquet)]
    P --> O
    classDef file stroke:#f7a41d,stroke-width:2px
    class F,O,I file
    linkStyle default stroke:#8b949e
```

<p align="center"><sub><b>Figure 1.</b> The thick lines are the usual path: a file opened by a <code>Reader</code>, streamed as batches of whole records, handed out as Arrow arrays, and written back as Parquet.</sub></p>

## Start here

- [Getting started](Getting-Started): add zarrow to a Zig project and read your first file.

## The file

- [Inside a Parquet file](Inside-a-Parquet-File): row groups, column chunks, pages, and the definition and repetition levels that carry nulls and lists.

## Reading

- [Reading columns](Reading-Columns): one column at a time, as a whole chunk or page by page.
- [Record batches](Record-Batches): rows of several columns at once, in batches that never split a record.
- [Filters and pruning](Filters-and-Pruning): which row groups and pages a filter lets the reader skip, and what it still returns.

## Arrow

- [Arrow exchange](Arrow-Exchange): Arrow C Data arrays and streams, in and out, and who frees what.
- [Arrow IPC](Arrow-IPC): Arrow streams and files on disk or on a socket.

## Writing

- [Writing files](Writing-Files): three writers, their options, and the files they produce.

## Running it

- [Memory and limits](Memory-and-Limits): every buffer zarrow keeps, its limit, and what the limit leaves out.
- [Errors](Errors): the named errors, whose fault each one is, and what state a failure leaves.
- [Coverage](Coverage): the types, encodings, codecs, and Arrow formats zarrow reads and writes, and how that is checked.
