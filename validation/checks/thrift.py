"""Reads what a Parquet file states of itself, without any library.

A struct of Thrift's compact protocol is a dict of its fields by their number in
parquet.thrift. Bytes and texts are bytes.
"""

import struct


class Compact:
    def __init__(self, data, at=0):
        self.data = data
        self.at = at

    def byte(self):
        self.at += 1
        return self.data[self.at - 1]

    def varint(self):
        value = shift = 0
        while True:
            part = self.byte()
            value |= (part & 0x7F) << shift
            if part < 0x80:
                return value
            shift += 7

    def integer(self):
        value = self.varint()
        return value >> 1 ^ -(value & 1)

    def value(self, kind):
        if kind in (1, 2):
            return kind == 1
        if kind == 3:
            return self.byte()
        if kind in (4, 5, 6):
            return self.integer()
        if kind == 7:
            self.at += 8
            return struct.unpack("<d", self.data[self.at - 8:self.at])[0]
        if kind == 8:
            size = self.varint()
            self.at += size
            return bytes(self.data[self.at - size:self.at])
        if kind in (9, 10):
            head = self.byte()
            size = head >> 4 if head >> 4 < 15 else self.varint()
            return [self.byte() == 1 if head & 15 in (1, 2) else self.value(head & 15) for _ in range(size)]
        if kind == 12:
            return self.struct()
        raise ValueError(f"unknown compact type {kind}")

    def struct(self):
        fields, number = {}, 0
        while head := self.byte():
            number = number + (head >> 4) if head >> 4 else self.integer()
            fields[number] = self.value(head & 15)
        return fields


def footer(data):
    """The FileMetaData at the end of a whole file."""
    return Compact(data, len(data) - 8 - int.from_bytes(data[-8:-4], "little")).struct()


def pages(data, chunk):
    """Each page of a chunk (its ColumnMetaData): the offset, the size with the header, and the header."""
    at = min(chunk[9], chunk.get(11, chunk[9]))
    end = at + chunk[7]
    while at < end:
        reader = Compact(data, at)
        header = reader.struct()
        size = reader.at + header[3] - at
        yield at, size, header
        at += size
    if at != end:
        raise ValueError(f"the last page ends {at - end} bytes past its chunk")
