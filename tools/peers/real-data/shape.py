"""Smoke check of the real-data installation: every file of corpus.tsv is present
and has the rows and top-level fields the corpus records for it.

    peer-python -I shape.py PREFIX CORPUS
"""

import sys

import pyarrow.parquet as pq


def main() -> None:
    if len(sys.argv) != 3:
        sys.exit(__doc__.strip())
    prefix, corpus = sys.argv[1], sys.argv[2]
    for line in open(corpus):
        if line.startswith("#") or line.startswith("file\t"):
            continue
        name, _, _, _, _, _, _, rows, fields = line.rstrip("\n").split("\t")
        parquet = pq.ParquetFile(f"{prefix}/{name}")
        found = (parquet.metadata.num_rows, len(parquet.schema_arrow))
        if found != (int(rows), int(fields)):
            sys.exit(f"{name}: rows and fields are {found}, corpus records {(int(rows), int(fields))}")


if __name__ == "__main__":
    main()
