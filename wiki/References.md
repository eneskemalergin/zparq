# References

The specifications that zparq follows, and the papers behind the parts of them that are hardest to guess.

## Parquet

- [Apache Parquet format](https://github.com/apache/parquet-format): the footer, the pages, and their Thrift definitions. The parts that a reader of this wiki may want to see in the original:
  - [Encodings](https://github.com/apache/parquet-format/blob/master/Encodings.md): how the values and levels of a page are stored.
  - [Compression](https://github.com/apache/parquet-format/blob/master/Compression.md): the codecs, and why there are two LZ4s.
  - [Logical types](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md): what makes an INT32 a date, and the shapes of lists and maps.
  - [Page index](https://github.com/apache/parquet-format/blob/master/PageIndex.md): the ColumnIndex and the OffsetIndex.
- [Parquet testing files](https://github.com/apache/parquet-testing): the corpus that every reader can check itself against.
- Melnik S, Gubarev A, Long JJ, Romer G, Shivakumar S, Tolton M, Vassilakis T. Dremel: interactive analysis of web-scale datasets. *Proceedings of the VLDB Endowment* 3, 330-339 (2010). doi:10.14778/1920841.1920886. The source of repetition and definition levels ([Inside a Parquet file](Inside-a-Parquet-File#levels)).
- Lemire D, Boytsov L. Decoding billions of integers per second through vectorization. *Software: Practice and Experience* 45, 1-29 (2015). doi:10.1002/spe.2203. The packing that `delta_binary_packed` is adapted from ([Codecs and encodings](Codecs-and-Encodings#encodings)).

## Arrow

- [Columnar format](https://arrow.apache.org/docs/format/Columnar.html): the buffers of each array type, and the IPC stream and file ([Arrow IPC](Arrow-IPC)).
- [C data interface](https://arrow.apache.org/docs/format/CDataInterface.html) and [C stream interface](https://arrow.apache.org/docs/format/CStreamInterface.html): the structs that zparq hands over, their format strings, and who releases them ([Arrow exchange](Arrow-Exchange)).
- [PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html): the method that lets Python libraries take those streams from each other ([Recipes](Recipes#hand-the-rows-to-python)).

## Codecs

- Zstandard: [RFC 8878](https://www.rfc-editor.org/rfc/rfc8878). Gzip: [RFC 1952](https://www.rfc-editor.org/rfc/rfc1952). Brotli: [RFC 7932](https://www.rfc-editor.org/rfc/rfc7932).
- Snappy: its [format description](https://github.com/google/snappy/blob/main/format_description.txt). zparq's encoder and decoder follow snappy 1.2.2.
- LZ4: the [block format](https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md), and the [frame format](https://github.com/lz4/lz4/blob/dev/doc/lz4_Frame_format.md) for Arrow IPC.
