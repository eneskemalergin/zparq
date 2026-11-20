import sys
import pyarrow as pa
import pyarrow.parquet as pq

reader = pa.ipc.open_file(sys.argv[1])
table = reader.read_all()
print("batches:", reader.num_record_batches, "rows:", table.num_rows)
print(table.schema)
print("same as the Parquet file:", table.equals(pq.read_table(sys.argv[2])))
