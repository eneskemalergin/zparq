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

## Where to start

New here? [Install zparq](Installation), then follow [Getting started](Getting-Started), which reads a file and writes one. If you came with a job, [Recipes](Recipes) probably has the program for it.

**Both ways**

- [Tables of structs](Tables-of-Structs): a struct for the rows, and nothing else to describe. The shortest way to read and to write.

**Read**

- [Reading columns](Reading-Columns): one column, whole or page by page.
- [Record batches](Record-Batches): several columns as rows, in batches of whole records.
- [Rows by range](Rows-by-Range): any rows of a file, few or many, by their numbers.
- [Filters and pruning](Filters-and-Pruning): skip the row groups and pages a filter rules out.

**Write**

- [Writing files](Writing-Files): the four writers, and which one takes what you have.
- [Codecs and encodings](Codecs-and-Encodings): make files smaller, or faster to read.
- [Metadata and statistics](Metadata-and-Statistics): what a file says about itself, and how readers use it.

**Exchange**

- [Arrow exchange](Arrow-Exchange): export arrays and streams to Arrow code, or import them.
- [Arrow IPC](Arrow-IPC): write and read Arrow streams and files.

**Look things up**

- [Inside a Parquet file](Inside-a-Parquet-File): the file's structure, before any call.
- [Memory and limits](Memory-and-Limits): what each part holds, how to cap it, and the few sizes that are refused.
- [Errors](Errors): the named failures, and what each one leaves behind.
- [Coverage](Coverage): what zparq reads and writes, and how that is checked.

**Compare and develop**

- [Performance](Performance): the time and memory of common jobs, beside other readers and writers.
- [Comparing with other readers](Comparing-with-Other-Readers): when to take another one, and where values differ.
- [References](References): the specifications behind it all.
- [For contributors](For-Contributors): build, test, and measure a change.
