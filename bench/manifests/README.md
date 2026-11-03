# Benchmark manifests

A manifest is an explicit list of benchmark cases. It is the stable way to
add new datasets, tiers, or requested output modes without editing the
harness.

The `physical-compare.json` manifest selects physical leaf APIs. zarrow's spaced values and libparquet's dense values with levels remain distinct output groups.

Use one or more manifests:

```bash
python3 bench/bench.py run \
  --manifest bench/manifests/kikkon-1048576.json

python3 bench/bench.py status \
  --manifest bench/manifests/kikkon-1048576.json \
  --manifest bench/manifests/physical-compare.json
```

Without `--manifest`, the harness discovers `benches_*.parquet` under
`--data-dir` and uses the columns `int64`, `float64`, `string`, and `bool`.
It generates those files when none exist. Manifests select explicit cases
and are the way to add datasets, tiers, or requested output modes.

## Schema

```json
{
  "schema_version": 1,
  "name": "optional display name",
  "description": "optional description",
  "data_dir": "optional/path",
  "cases": [
    {
      "id": "stable-case-id",
      "file": "relative/to/data_dir.parquet",
      "column": "int64",
      "reduction": "sum_i64_mod64",
      "tier": "tiny",
      "output": "arrow_array",
      "notes": "optional"
    }
  ]
}
```

- `data_dir`: optional. Relative paths are resolved from the manifest
  directory. When omitted, the CLI `--data-dir` is used. This lets one manifest
  own a dataset outside `data/bench/`.
- `file`: required. Relative to the manifest data directory unless absolute.
- `column`: required. A top-level column name or a dotted leaf path.
- `reduction`: optional. Defaults from the column name for the four standard
  columns; any other column needs a reduction. The current reductions are
  `sum_i64_mod64`, `sum_f64_bit_patterns`, `utf8_bytes`, `true_count`,
  `bytes_sum_mod64`, and `record_fields`. `bytes_sum_mod64` sums every byte of a
  binary or string column, where `utf8_bytes` sums the lengths. A
  `record_fields` case names several top-level fields in `column`, separated by
  commas; each field is reduced by its type.
- `tier`: optional, default `default`. Use it to select subsets with `--tier`.
  Suggested values are `tiny`, `small`, `medium`, and `stress`. The real-data
  and dictionary manifests use `zstd`, `wide`, `bytes`, and `dictionary`.
- `output`: optional. When set, only tools that produce that output are eligible, except `physical_column`, which selects the `spaced_leaf` and `dense_leaf_levels` family. Current output names are `dense_batch`, `arrow_array`,
  `spaced_leaf`, `dense_leaf_levels`, `arrow_table`, `record_batch`, and `sql`. When omitted, the case is an
  aggregate reduction and tools in every output group are eligible; the report
  still groups results by output.
- `id`: optional but recommended. If omitted, an id is derived from the file,
  column, reduction, and requested output. Duplicate ids are rejected.

## Rules

- Keep ordinary unit tests independent of manifests and exploration data.
- Use `--tier` to select a prepared subset rather than editing manifests for
  each run.
- A manifest can describe unsupported features. Those cases remain visible in
  the report with exclusion reasons; they are not silently dropped.
- Changing a case definition changes its cache identity. Changing only `tier`
  does not change the measurement identity.
