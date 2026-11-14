"""Helpers shared by the Python tools that read Parquet files.

Standard library only, so the benchmark harness can import it without PyArrow.

- ALLOCATOR_TUNABLES: the glibc settings zparq's processes run with.
- buffer_view: the bytes of an Arrow buffer, for digests.
- thrift_struct and page_header: the Thrift compact reader of a page header.
"""

# zparq's large page bodies are fresh allocations: huge pages fault them in more
# cheaply, and a 32 MiB mmap threshold serves bodies below it from the heap, which
# keeps freed memory for the next page instead of unmapping it.
ALLOCATOR_TUNABLES = "glibc.malloc.hugetlb=1:glibc.malloc.mmap_threshold=33554432"


def buffer_view(buffer, size):
    """The first SIZE bytes of an Arrow buffer, or empty bytes when it has none."""
    if buffer is None or size == 0:
        return b""
    return memoryview(buffer)[:size]


def _varint(buf, p):
    shift = result = 0
    while True:
        byte = buf[p]
        p += 1
        result |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            return result, p


def _zigzag(value):
    return (value >> 1) ^ -(value & 1)


def _thrift_value(buf, p, kind):
    if kind in (1, 2):
        return kind == 1, p
    if kind == 3:
        return buf[p], p + 1
    if kind in (4, 5, 6):
        value, p = _varint(buf, p)
        return _zigzag(value), p
    if kind == 7:
        return None, p + 8
    if kind == 8:
        size, p = _varint(buf, p)
        return bytes(buf[p:p + size]), p + size
    if kind in (9, 10):
        header = buf[p]
        p += 1
        size, element = header >> 4, header & 0x0F
        if size == 15:
            size, p = _varint(buf, p)
        items = []
        for _ in range(size):
            item, p = _thrift_value(buf, p, element)
            items.append(item)
        return items, p
    if kind == 12:
        return thrift_struct(buf, p)
    raise ValueError(f"unknown thrift type {kind}")


def thrift_struct(buf, p=0):
    """The struct at P of a compact-protocol buffer: its fields by id, and the offset after it.

    Raises IndexError when the buffer ends inside the struct."""
    fields, last = {}, 0
    while True:
        header = buf[p]
        p += 1
        if header == 0:
            return fields, p
        kind, delta = header & 0x0F, header >> 4
        if delta:
            field_id = last + delta
        else:
            raw, p = _varint(buf, p)
            field_id = _zigzag(raw)
        last = field_id
        value, p = _thrift_value(buf, p, kind)
        fields[field_id] = value


class PageHeaderError(ValueError):
    pass


def page_header(handle, position, budget):
    """The PageHeader at POSITION of HANDLE: its fields and its length in bytes.

    The read window starts at 512 bytes and doubles until the header fits; it
    never grows past BUDGET bytes."""
    window = 512
    while True:
        handle.seek(position)
        buf = handle.read(window)
        try:
            return thrift_struct(buf, 0)
        except IndexError:
            if len(buf) < window or window >= budget:
                raise PageHeaderError(f"page header at {position} does not fit {window} bytes")
            window *= 2
