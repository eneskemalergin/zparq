# zparq

zparq is a Zig library for Apache Parquet and Arrow. It reads a Parquet file into the columns or rows you ask for, hands them to Arrow code, and writes Parquet back. It opens nothing on its own and starts no threads: you give it the bytes or the file, the allocator, and the sink.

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

## What do you want to do?

- [Getting started](Getting-Started): build a program that reads every column of a file.
- [Reading columns](Reading-Columns): read one column whole, or page by page.
- [Record batches](Record-Batches): stream several columns as rows, in batches of whole records.
- [Filters and pruning](Filters-and-Pruning): skip the row groups and pages a filter rules out.
- [Arrow exchange](Arrow-Exchange): export arrays and streams to Arrow code, or import them.
- [Arrow IPC](Arrow-IPC): write and read Arrow streams and files.
- [Writing files](Writing-Files): write Parquet from columns, primitive batches, or Arrow arrays.
- [Memory and limits](Memory-and-Limits): every buffer's limit, the error it returns, and what it leaves out.

For background, [Inside a Parquet file](Inside-a-Parquet-File) explains the file's structure before any call, [Errors](Errors) lists the named failures, and [Coverage](Coverage) lists what zparq reads and writes.
