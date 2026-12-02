"""One line of a dump as text: a leaf of one row group, without parsing its values.

Both dumps write a leaf as one JSON object whose values are hexadecimal strings, so two
leaves with the same text hold the same values. A comparison of the text takes a
hundredth of the time that parsing it does. It says only that two leaves agree:
to name what differs, the caller parses them.
"""

from array import array
import json

VALUES = b',"values":['
DEFINITION = b',"definition_levels":'
REPETITION = b',"repetition_levels":'
JULIAN_DAY_OF_UNIX_EPOCH = 2440588
NANOSECONDS_PER_DAY = 86_400 * 10**9
INT32 = 1
INT64 = 2
INT96 = 3
FIXED_LEN_BYTE_ARRAY = 7


class Leaf:
    """A line cut into its counts (`head`, parsed) and the text of its three arrays,
    without their brackets. An array that is null is empty text here."""

    def __init__(self, raw):
        line = raw.rstrip(b"\n")
        # No value holds a quote or a bracket, and a name's quotes are escaped, so the
        # first match of each of these is the field itself.
        start = line.index(VALUES)
        stop = line.index(b"]", start + len(VALUES))
        definition = line.index(DEFINITION, stop)
        repetition = line.index(REPETITION, definition)
        if not line.endswith(b"}"):
            raise ValueError("an unfinished line")
        self.head = json.loads(line[:start] + line[stop + 1:definition] + b"}")
        self.values = line[start + len(VALUES):stop]
        self.definition = _levels(line[definition + len(DEFINITION):repetition])
        self.repetition = _levels(line[repetition + len(REPETITION):-1])
        self.has_levels = line[definition + len(DEFINITION):repetition] != b"null"


def _levels(text):
    if text == b"null":
        return b""
    if text[:1] != b"[" or text[-1:] != b"]":
        raise ValueError("levels are not a list")
    return text[1:-1]


def agree(zparq, peer):
    """Whether two lines hold the same leaf: zparq's, in any layout, and parquet-rs's.
    False also when the text cannot tell, as for levels of two digits."""
    try:
        z, r = Leaf(zparq), Leaf(peer)
    except ValueError:
        return False
    if any(z.head[name] != r.head[name] for name in ("path", "physical", "rows")):
        return False
    if z.has_levels:
        return z.values == r.values and z.definition == r.definition and z.repetition == r.repetition
    highest = r.head["max_definition_level"]
    if r.head["max_repetition_level"] != 0 or highest > 9:
        return False
    if z.values.replace(b",null", b"").removeprefix(b"null").removeprefix(b",") != r.values:
        return False
    if highest == 0:
        return b"null" not in z.values
    # One character per row on both sides: a quote pair is a value, and the u of null none.
    kept = z.values.translate(None, b"0123456789abcdefnl,").replace(b'""', b"1").replace(b"u", b"0")
    present = bytes.maketrans(b"0123456789", b"".join(b"1" if digit == highest else b"0" for digit in range(10)))
    return kept == r.definition.translate(present, b",")


def numbers(leaf):
    """The values as integers of eight bytes, the highest first, so that two storages of
    one number are the same bytes: an INT32 or INT64, an INT96 as the nanoseconds since the Unix
    epoch, and a big-endian FIXED_LEN_BYTE_ARRAY, as a decimal is stored."""
    raw = bytes.fromhex(leaf.values.translate(None, b'",').decode())
    physical = leaf.head["physical"]
    if physical in (INT32, INT64):
        found = array("q", array("i" if physical == INT32 else "q", raw))
    elif physical == INT96:
        nanoseconds, days = array("q", _columns(raw, 12, 0, 8)), array("i", _columns(raw, 12, 8, 4))
        found = array("q", [(day - JULIAN_DAY_OF_UNIX_EPOCH) * NANOSECONDS_PER_DAY + within for day, within in zip(days, nanoseconds)])
    elif physical == FIXED_LEN_BYTE_ARRAY:
        width = (leaf.values.index(b'"', 1) - 1) // 2 if leaf.values else 1
        signs = bytes(0xFF if byte >> 7 else 0 for byte in range(256))
        sign = raw[0::width].translate(signs)
        out = bytearray(len(sign) * 8)
        for place in range(1, max(width, 8) + 1):
            byte = raw[width - place::width] if place <= width else sign
            if place <= 8:
                out[8 - place::8] = byte
            if place > 8 and byte != sign or place == 8 and byte.translate(signs) != sign:
                raise ValueError("a number of more than eight bytes")
        return bytes(out)
    else:
        raise ValueError(f"physical type {physical} holds no number that is compared")
    found.byteswap()
    return found.tobytes()


def _columns(raw, width, start, size):
    """The bytes start to start + size of every `width` bytes of raw."""
    out = bytearray(len(raw) // width * size)
    for place in range(size):
        out[place::size] = raw[start + place::width]
    return bytes(out)
