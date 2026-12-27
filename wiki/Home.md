# zparq

zparq is a Zig library for Apache Parquet files and Arrow data. It reads a file into the columns or rows you ask for, passes them to Arrow code, and writes Parquet.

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

<p align="center"><sub><b>Figure 1.</b> The thick lines show the usual path: open a file with a <code>Reader</code>, stream it as batches of rows, hand them out as Arrow arrays, and write them back as Parquet.</sub></p>

New here? [Install zparq](Installation) and follow [Getting started](Getting-Started). If you have a specific job in mind, look in [Recipes](Recipes) first.

**Start**

- [Installation](Installation): add zparq to a project, and choose a build mode.
- [Getting started](Getting-Started): write a table, read it back, and inspect a file you do not know.
- [Tables of structs](Tables-of-Structs): read and write rows as Zig structs.
- [Recipes](Recipes): a short program for each common job.

**The file**

- [Inside a Parquet file](Inside-a-Parquet-File): row groups, pages, levels, and statistics.

**Read**

- [Reading columns](Reading-Columns): one column, whole or page by page.
- [Record batches](Record-Batches): rows over several columns, in batches.
- [Rows by range](Rows-by-Range): rows by their position in the file.
- [Filters and pruning](Filters-and-Pruning): skip row groups and pages that cannot match.

**Write**

- [Writing files](Writing-Files): the four writers, and when to use which.
- [Codecs and encodings](Codecs-and-Encodings): trade file size against speed.
- [Metadata and statistics](Metadata-and-Statistics): key-value pairs, sort order, bounds, and the page index.

**Arrow**

- [Arrow exchange](Arrow-Exchange): export arrays and streams to Arrow code, or import them.
- [Arrow IPC](Arrow-IPC): write and read Arrow streams and files.

**Look things up**

- [Memory and limits](Memory-and-Limits): what zparq keeps in memory, and how to cap it.
- [Errors](Errors): what each error means, and what you can still do after it.
- [Coverage](Coverage): every type, encoding, and codec, and how they are checked.

**Compare**

- [Performance](Performance): time and memory next to other readers and writers.
- [Comparing with other readers](Comparing-with-Other-Readers): when another reader fits better, and where values differ.
- [References](References): the specifications.

**Develop**

- [For contributors](For-Contributors): build, test, and measure a change.
