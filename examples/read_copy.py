import sys
import pyarrow.parquet as pq

meta = pq.ParquetFile(sys.argv[1]).metadata
print("created_by:", meta.created_by)
group = meta.row_group(0)
for i in range(group.num_columns):
    column = group.column(i)
    print(column.path_in_schema, column.compression, "/".join(column.encodings),
          "min", column.statistics.min, "max", column.statistics.max, "nulls", column.statistics.null_count)
table = pq.read_table(sys.argv[1])
print(table.to_pydict())
print("same as the source columns:", table.equals(pq.read_table(sys.argv[2], columns=table.column_names)))
