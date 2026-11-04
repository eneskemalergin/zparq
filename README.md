# zarrow

A Zig library that reads and writes Apache Parquet and exchanges Arrow C Data. Its C dependencies are the system libzstd (`libzstd-devel` on Fedora), which decodes and encodes Zstd pages, libbrotlidec and libbrotlienc (`brotli-devel`), which decode and encode Brotli pages, snappy 1.2.2, which the build fetches and compiles in (or the system libsnappy, `snappy-devel`, with `-Dsnappy=system`), which decodes and encodes Snappy pages, liblz4 (`lz4-devel`), which decodes LZ4 blocks and encodes LZ4_RAW pages, and libdeflate (`libdeflate-devel`), which decodes and encodes Gzip pages. It is in early development: version 0.0.0, no stable API yet, checked on Linux x86_64 only.

## Build

Requires Zig 0.16.0.

```bash
zig build test --summary all
zig build test -Doptimize=ReleaseFast --summary all
```

Add it to a Zig project as a dependency and import the `zarrow` module. The API, its lifetimes, and its limits are described in `docs/api.md` in the source repository.

## Checks

`tests/` holds the unit tests that `zig build test` runs. In the source repository, `validation/` checks whole files against PyArrow and parquet-rs, the Apache parquet-testing corpus, a pinned corpus of real-world files (values, peak memory, and time against PyArrow, Arrow C++, parquet-rs, DuckDB, Polars, DataFusion, and ClickHouse), damaged input, leaks, and coverage; `bench/` times zarrow against other Parquet readers; `tools/` installs the readers and the corpus they compare with. Each folder has its own README there.

## License

Apache License 2.0; see [LICENSE](LICENSE).
