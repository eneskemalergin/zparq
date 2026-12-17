"""What a file that zparq wrote states of its row groups, chunks, and pages, against the rows that
PyArrow reads from it and the options that it was written with.

The bytes of a bound are those of PLAIN, in the order of the column's type, and floats have
IEEE 754 total order without their NaNs, unless there is nothing else. The bound of a byte array
may be shorter than the value, if it is no text cut inside a character and says so. Each bound is
there that is not too long. A page without values is PLAIN, whatever is asked for.
"""

import pyarrow as pa
import pyarrow.parquet as pq

from arrow_values import BYTE_ARRAY, BOOLEAN, Values
from equality import leaf_count
from thrift import Compact, footer, pages

CODECS = ("uncompressed", "snappy", "gzip", "lzo", "brotli", "lz4", "zstd", "lz4_raw")
ENCODINGS = {"plain": 0, "rle": 3, "delta_binary_packed": 5, "delta_length_byte_array": 6, "delta_byte_array": 7, "byte_stream_split": 9}
RLE_DICTIONARY = 8
DICTIONARY_PAGE = 2
# By the number of the physical type, the option that names its encoding.
OPTION = ("boolean", "integer", "integer", None, "float", "float", "byte_array", "fixed_len_byte_array")


def audit(path, options):
    """The faults of a file, each as a text."""
    data = path.read_bytes()
    said = footer(data)
    file = pq.ParquetFile(path)
    table = file.read()
    own = {column["path"]: {name: value for name, value in column.items() if value is not None} for column in options["columns"]}
    fields = [number for number, field in enumerate(table.schema) for _ in range(leaf_count(field.type))]
    faults = []
    first = 0
    orders = said.get(7, []) if options["statistics"] or options["page_index"] else None
    for number, group in enumerate(said[4]):
        chunks = [chunk[3] for chunk in group[1]]
        if group[2] != sum(chunk[6] for chunk in chunks) or group.get(6, 0) not in (0, sum(chunk[7] for chunk in chunks)):
            faults.append(f"group {number}: its sizes are not those of its chunks")
        for leaf, chunk in enumerate(group[1]):
            name = ".".join(part.decode() for part in chunk[3][3])
            column = table.column(fields[leaf])
            values = None if pa.types.is_nested(column.type) else Bounds(column.slice(first, group[3]), chunk[3][1], file.schema.column(leaf).length)
            if values and orders is not None and not values.unordered and orders[leaf:leaf + 1] != [{2 if values.total else 1: {}}]:
                faults.append(f"{name}: its order is {orders[leaf:leaf + 1]}")
            faults += [f"group {number}, {name}: {fault}" for fault in chunk_faults(data, chunk, group[3], values, {**options, **own.get(name, {})}, name in own)]
        first += group[3]
    if said[3] != first or table.num_rows != first:
        faults.append(f"{said[3]} rows stated, {first} in the groups, {table.num_rows} read")
    return faults


def chunk_faults(data, chunk, rows, values, options, own):
    said = chunk[3]
    physical = said[1]
    walked = list(pages(data, said))
    held = [page for page in walked if page[2][1] != DICTIONARY_PAGE]
    second = options["page_version"] == "v2"
    if any(page[2][1] != (3 if second else 0) for page in held) or len(walked) - len(held) != (11 in said) or (11 in said and walked[0][2][1] != DICTIONARY_PAGE):
        yield f"pages of the types {[page[2][1] for page in walked]}"
        return
    heads = [page[2][8 if second else 5] for page in held]
    used = {head[4 if second else 2] for head in heads}
    empty = second and any(head[1] == head[2] for head in heads) or not second and (values is None or None in values.keys)
    if CODECS[said[4]] != options["compression"]:
        yield f"compressed with {CODECS[said[4]]}, not {options['compression']}"
    if held and said[9] != held[0][0]:
        yield f"its data starts at {said[9]}, its first data page at {held[0][0]}"
    if any((4 in page[2]) != options["checksums"] for page in walked):
        yield "checksums where none are asked for, or none"
    if not used <= set(said[2]):
        yield f"pages use the encodings {used}, the footer names {said[2]}"
    if sum(head[1] for head in heads) != said[5] or said[6] != sum(page[1] - page[2][3] + page[2][2] for page in walked):
        yield "its counts or sizes are not those of its pages"
    policy = options["dictionary"]
    allowed = policy if own and isinstance(policy, bool) else "encoding" not in options and (policy in ("all", "auto") or policy == "byte_arrays" and physical == BYTE_ARRAY)
    asked = options.get("encoding") or options["encodings"][OPTION[physical]]
    if RLE_DICTIONARY in used and not (allowed and physical != BOOLEAN) or asked != "auto" and not used - {RLE_DICTIONARY} <= {ENCODINGS[asked], *([ENCODINGS["plain"]] if empty else [])}:
        yield f"pages use the encodings {used}, asked for {asked} with dictionaries {policy}"

    if (12 in said) != options["statistics"] or (4 in chunk) != options["page_index"]:
        yield "statistics or a page index where none is asked for, or none"
    if values and 12 in said:
        stated = said[12]
        nulls, nans, least, greatest = values.summary(0, rows)
        if stated.get(3) != nulls or values.total and stated.get(9) != nans:
            yield f"{stated.get(3)} nulls and {stated.get(9)} NaNs stated, {nulls} and {nans} there"
        if not values.states(least, greatest, stated.get(6), stated.get(5), stated.get(8), stated.get(7), options):
            yield f"bounds {stated.get(6)} to {stated.get(5)} stated, {least} to {greatest} there"
    if 4 not in chunk:
        return
    places = Compact(data, chunk[4]).struct()[1]
    if [(place[1], place[2]) for place in places] != [page[:2] for page in held] or places[0][3] != 0:
        yield "the offset index names other pages"
        return
    starts = [place[3] for place in places] + [rows]
    if second and any(end - start != head[3] for start, end, head in zip(starts, starts[1:], heads)) or values and any(end - start != head[1] for start, end, head in zip(starts, starts[1:], heads)):
        yield "the offset index gives pages other rows"
        return
    if not values:
        return
    summaries = [values.summary(start, end) for start, end in zip(starts, starts[1:])]
    if second and any(head[2] != nulls for head, (nulls, *_) in zip(heads, summaries)):
        yield "a page header counts other nulls"
    if 6 not in chunk:
        if all(least is None or values.fits(least, options) and values.fits(greatest, options) for _, _, least, greatest in summaries):
            yield "no column index"
        return
    index = Compact(data, chunk[6]).struct()
    order = []
    for number, (nulls, _, least, greatest) in enumerate(summaries):
        low, high = index[2][number], index[3][number]
        if index[1][number] != (least is None) or index[5][number] != nulls:
            yield f"page {number}: {index[5][number]} nulls stated, {nulls} there"
        elif least is not None:
            if not values.states(least, greatest, low, high, None, None, options):
                yield f"page {number}: bounds {low} to {high} stated, {least} to {greatest} there"
            order.append((low, high) if values.cut else (least, greatest))
    rises = all(a[0] <= b[0] and a[1] <= b[1] for a, b in zip(order, order[1:]))
    falls = all(a[0] >= b[0] and a[1] >= b[1] for a, b in zip(order, order[1:]))
    if index[4] != (0 if not order else 1 if rises else 2 if falls else 0):
        yield f"boundary order {index[4]}"


class Bounds(Values):
    def summary(self, start, end):
        """The nulls and the NaNs of some rows, and the least and the greatest value."""
        present = [key for key in self.keys[start:end] if key is not None]
        nans = 0
        if self.total:
            numbers = [key for key in present if 2 * self.sign - 1 - self.infinity <= key <= self.infinity]
            nans = len(present) - len(numbers)
            present = numbers or present
        return self.keys[start:end].count(None), nans, min(present, default=None), max(present, default=None)

    def fits(self, key, options):
        return not self.unordered and len(self.plain(key)) <= options["max_bound_bytes"]

    def states(self, least, greatest, low, high, low_exact, high_exact, options):
        return all(self.bounds(key, stated, exact, above, options) for key, stated, exact, above in ((least, low, low_exact, False), (greatest, high, high_exact, True)))

    def bounds(self, key, stated, exact, above, options):
        if key is None or stated is None:
            return stated is None and (key is None or not self.fits(key, options))
        value, limit = self.plain(key), options["truncate_bounds"]
        if stated == value:
            return exact is not False and len(stated) <= options["max_bound_bytes"]
        if exact or not self.cut or limit is None or not len(stated) <= limit < len(value):
            return False
        if self.text and stated.decode("utf-8", "replace").encode() != stated:
            return False
        return stated > value if above else value.startswith(stated)
