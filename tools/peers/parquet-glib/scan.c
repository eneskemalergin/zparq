/* Official Parquet C API: Apache parquet-glib 23.0.1.
 * That is the C binding in Arrow, on top of the same libparquet.
 * One thread. Same reduction as the other scanners.
 */

#include <arrow-glib/arrow-glib.h>
#include <parquet-glib/parquet-glib.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void die(GError *error) {
  fprintf(stderr, "%s\n", error->message);
  g_error_free(error);
  exit(1);
}

static int bit_set(const guint8 *bits, gint64 index) {
  return (bits[index >> 3] >> (index & 7)) & 1;
}

static const guint8 *bitmap_bytes(GArrowBuffer *buffer, GBytes **out_bytes) {
  *out_bytes = garrow_buffer_get_data(buffer);
  gsize size = 0;
  return g_bytes_get_data(*out_bytes, &size);
}

/* Byte arrays sum their lengths, or with bytes_sum every byte of their values. */
static uint64_t reduce_array(GArrowArray *array, int bytes_sum) {
  const gint64 length = garrow_array_get_length(array);
  const gint64 offset = garrow_array_get_offset(array);
  const gint64 nulls = garrow_array_get_n_nulls(array);
  GArrowBuffer *bitmap_buf = nulls == 0 ? NULL : garrow_array_get_null_bitmap(array);
  GBytes *bitmap_bytes_owner = NULL;
  const guint8 *bitmap = NULL;
  if (bitmap_buf != NULL) bitmap = bitmap_bytes(bitmap_buf, &bitmap_bytes_owner);

  uint64_t acc = 0;
  switch (garrow_array_get_value_type(array)) {
    case GARROW_TYPE_INT64: {
      gint64 nvals = 0;
      const gint64 *values =
          garrow_int64_array_get_values(GARROW_INT64_ARRAY(array), &nvals);
      uint64_t sum = 0;
      for (gint64 i = 0; i < length; i++) {
        if (bitmap != NULL && !bit_set(bitmap, offset + i)) continue;
        sum += (uint64_t)values[offset + i];
      }
      acc = (uint64_t)sum;
      break;
    }
    case GARROW_TYPE_DOUBLE: {
      gint64 nvals = 0;
      const gdouble *values =
          garrow_double_array_get_values(GARROW_DOUBLE_ARRAY(array), &nvals);
      uint64_t bits_sum = 0;
      for (gint64 i = 0; i < length; i++) {
        if (bitmap != NULL && !bit_set(bitmap, offset + i)) continue;
        uint64_t bits;
        memcpy(&bits, &values[offset + i], sizeof bits);
        bits_sum += bits;
      }
      acc = bits_sum;
      break;
    }
    case GARROW_TYPE_BOOLEAN: {
      GArrowBuffer *data = garrow_primitive_array_get_data_buffer(GARROW_PRIMITIVE_ARRAY(array));
      GBytes *data_bytes = NULL;
      const guint8 *bits = bitmap_bytes(data, &data_bytes);
      uint64_t count = 0;
      for (gint64 i = 0; i < length; i++) {
        if (bitmap != NULL && !bit_set(bitmap, offset + i)) continue;
        if (bit_set(bits, offset + i)) count++;
      }
      acc = count;
      g_bytes_unref(data_bytes);
      g_object_unref(data);
      break;
    }
    case GARROW_TYPE_BINARY:
    case GARROW_TYPE_STRING:
    case GARROW_TYPE_LARGE_BINARY:
    case GARROW_TYPE_LARGE_STRING: {
      const GArrowType type = garrow_array_get_value_type(array);
      const int large = type == GARROW_TYPE_LARGE_BINARY || type == GARROW_TYPE_LARGE_STRING;
      GArrowBuffer *offsets_buf =
          large ? garrow_large_binary_array_get_offsets_buffer(GARROW_LARGE_BINARY_ARRAY(array))
                : garrow_binary_array_get_offsets_buffer(GARROW_BINARY_ARRAY(array));
      GBytes *offset_bytes = NULL;
      const void *raw = bitmap_bytes(offsets_buf, &offset_bytes);
      /* The value bytes are read only when they are summed. */
      GArrowBuffer *data_buf = NULL;
      GBytes *data_bytes = NULL;
      const guint8 *data = NULL;
      if (bytes_sum) {
        data_buf = large ? garrow_large_binary_array_get_data_buffer(GARROW_LARGE_BINARY_ARRAY(array))
                         : garrow_binary_array_get_data_buffer(GARROW_BINARY_ARRAY(array));
        if (data_buf != NULL) data = bitmap_bytes(data_buf, &data_bytes);
      }
      uint64_t total = 0;
      for (gint64 i = 0; i < length; i++) {
        if (bitmap != NULL && !bit_set(bitmap, offset + i)) continue;
        const gint64 start = large ? ((const int64_t *)raw)[offset + i] : ((const int32_t *)raw)[offset + i];
        const gint64 end = large ? ((const int64_t *)raw)[offset + i + 1] : ((const int32_t *)raw)[offset + i + 1];
        if (!bytes_sum) {
          total += (uint64_t)(end - start);
          continue;
        }
        for (gint64 j = start; j < end; j++) total += data[j];
      }
      acc = total;
      if (data_bytes != NULL) g_bytes_unref(data_bytes);
      if (data_buf != NULL) g_object_unref(data_buf);
      g_bytes_unref(offset_bytes);
      g_object_unref(offsets_buf);
      break;
    }
    default:
      fprintf(stderr, "unsupported arrow type %d\n", garrow_array_get_value_type(array));
      exit(1);
  }

  if (bitmap_bytes_owner != NULL) g_bytes_unref(bitmap_bytes_owner);
  if (bitmap_buf != NULL) g_object_unref(bitmap_buf);
  return acc;
}

static void scan(GArrowBuffer *bytes, const char *column, int64_t *rows, int64_t *nulls,
                 uint64_t *acc, int bytes_sum) {
  GArrowBufferInputStream *stream = garrow_buffer_input_stream_new(bytes);
  GError *error = NULL;
  GParquetArrowFileReader *reader = gparquet_arrow_file_reader_new_arrow(
      GARROW_SEEKABLE_INPUT_STREAM(stream), &error);
  if (error != NULL) die(error);
  gparquet_arrow_file_reader_set_use_threads(reader, FALSE);

  GArrowSchema *schema = gparquet_arrow_file_reader_get_schema(reader, &error);
  if (error != NULL) die(error);
  const gint index = garrow_schema_get_field_index(schema, column);
  if (index < 0) {
    fprintf(stderr, "missing column %s\n", column);
    exit(1);
  }
  GArrowChunkedArray *chunks =
      gparquet_arrow_file_reader_read_column_data(reader, index, &error);
  if (error != NULL) die(error);

  *rows = (int64_t)garrow_chunked_array_get_n_rows(chunks);
  *nulls = (int64_t)garrow_chunked_array_get_n_nulls(chunks);
  *acc = 0;
  const guint nchunks = garrow_chunked_array_get_n_chunks(chunks);
  for (guint i = 0; i < nchunks; i++) {
    GArrowArray *chunk = garrow_chunked_array_get_chunk(chunks, i);
    *acc += reduce_array(chunk, bytes_sum);
    g_object_unref(chunk);
  }

  g_object_unref(chunks);
  g_object_unref(schema);
  gparquet_arrow_file_reader_close(reader);
  g_object_unref(reader);
  g_object_unref(stream);
}

static GArrowBuffer *load(const char *path) {
  FILE *file = fopen(path, "rb");
  if (file == NULL) {
    perror(path);
    exit(1);
  }
  if (fseek(file, 0, SEEK_END) != 0) {
    perror(path);
    exit(1);
  }
  long size = ftell(file);
  if (size < 0) {
    perror(path);
    exit(1);
  }
  rewind(file);
  guint8 *data = g_malloc((gsize)size);
  if (fread(data, 1, (size_t)size, file) != (size_t)size) {
    fprintf(stderr, "short read %s\n", path);
    exit(1);
  }
  fclose(file);
  /* garrow_buffer_new wraps this pointer. It stays alive for the process. */
  return garrow_buffer_new(data, size);
}

int main(int argc, char **argv) {
  /* --reduction bytes_sum_mod64 sums every byte of a byte-array column instead of its lengths. */
  int bytes_sum = 0;
  int first = 1;
  if (argc >= 3 && strcmp(argv[1], "--reduction") == 0 && strcmp(argv[2], "bytes_sum_mod64") == 0) {
    bytes_sum = 1;
    first = 3;
  }
  if (argc - first < 3) {
    fprintf(stderr, "usage: parquet_scan [--reduction bytes_sum_mod64] <file> <column> <repeats>\n");
    return 2;
  }
  const int repeats = atoi(argv[first + 2]);
  GArrowBuffer *bytes = load(argv[first]);
  int64_t rows = 0, nulls = 0;
  uint64_t acc = 0;
  for (int i = 0; i < repeats; i++) scan(bytes, argv[first + 1], &rows, &nulls, &acc, bytes_sum);
  printf("rows=%ld nulls=%ld acc=%lu\n", (long)rows, (long)nulls, (unsigned long)acc);
  g_object_unref(bytes);
  return 0;
}
