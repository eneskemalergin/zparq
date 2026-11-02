# zarrow

A Zig library that reads and writes Apache Parquet and exchanges Arrow C Data, with no C dependency in the default build. It is in early development: version 0.0.0, no stable API yet, checked on Linux x86_64 only.

## Build

Requires Zig 0.16.0.

```bash
zig build test --summary all
zig build test -Doptimize=ReleaseFast --summary all
```

Add it to a Zig project as a dependency and import the `zarrow` module. The API, its lifetimes, and its limits are described in [docs/api.md](docs/api.md).

## Checks

`tests/` holds the unit tests that `zig build test` runs. [validation/](validation/README.md) checks whole files against PyArrow and parquet-rs, the Apache parquet-testing corpus, damaged input, leaks, and coverage; [bench/](bench/README.md) times zarrow against other Parquet readers. [tools/](tools/README.md) installs the readers both compare with.

## License

Not chosen yet.
