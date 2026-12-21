"""PyArrow's verdicts on what zparq read, from a process of its own: PyArrow may crash or hang on a
damaged file, and that must end neither a run nor count as agreement.
"""

import contextlib
import functools
import itertools
import json
from pathlib import Path
import subprocess
import sys
import threading


class PyArrow:
    def __init__(self, timeout=60):
        self.timeout = timeout
        self.process = None

    def verdicts(self, path, dump):
        """For each column that zparq read: agree, differ, or refused, and written where PyArrow does not
        agree, but the table does that the file was written from. None when PyArrow died."""
        keys = dump.readable()
        answer = self.ask({"path": str(path), "lines": len(keys)}, map(dump.line, keys))
        return None if answer is None else dict(zip(keys, answer))

    def ipc(self, damaged, written):
        """`ipc_verdict` of two files, or None when PyArrow died."""
        return self.ask({"ipc": [str(damaged), str(written)]})

    def ask(self, request, lines=()):
        if self.process is None or self.process.poll() is not None:
            self.process = subprocess.Popen([sys.executable, "-I", "-B", __file__], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        timer = threading.Timer(self.timeout, self.process.kill)
        timer.start()
        answer = b""
        try:
            self.process.stdin.write(json.dumps(request).encode() + b"\n")
            self.process.stdin.writelines(lines)
            self.process.stdin.flush()
            answer = self.process.stdout.readline()
        except OSError:
            pass
        finally:
            timer.cancel()
        if answer.endswith(b"\n"):
            return json.loads(answer)
        self.close()
        return None

    def close(self):
        if self.process is not None:
            self.process.kill()
            with contextlib.suppress(BrokenPipeError), self.process:
                self.process.wait()
            self.process = None


# The bytes of a row group that is read at once. Its values take many times as much as a dump.
WHOLE = 1 << 26


def column_verdicts(path, records):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from arrow_values import alone, comparable, leaves

    def by_itself(group, number):
        try:
            found = alone(file, group, number)
        except Exception:
            return None
        return found if found["rows"] == file.metadata.row_group(group).num_rows else None

    def verdict(group, record):
        # A damaged column can spoil the read of the others, and PyArrow takes the nulls of a struct from
        # one of its leaves. Then a leaf is right when it is read alone.
        column = file.schema.column(record["column"])
        ours = comparable(narrowed(record, column), column)
        whole = groups[group][record["column"]] if groups[group] else None
        if whole == ours:
            return "agree"
        single = by_itself(group, record["column"])
        if single == ours:
            return "agree"
        if source.exists() and written(group)[record["column"]] == ours:
            return "written"
        return "refused" if whole is None and single is None else "differ"

    @functools.cache
    def written(group):
        first = sum(file.metadata.row_group(before).num_rows for before in range(group))
        table = pa.ipc.open_file(source).read_all().slice(first, file.metadata.row_group(group).num_rows)
        return leaves(table, file.schema, fields=file.schema_arrow)

    try:
        file = pq.ParquetFile(path)
    except Exception:
        return ["refused"] * len(records)
    source = Path(path).with_suffix(".arrow")
    groups = {}
    for record in records:
        if record["group"] not in groups:
            try:
                whole = file.metadata.row_group(record["group"]).total_byte_size <= WHOLE
                groups[record["group"]] = leaves(file.read_row_group(record["group"]), file.schema) if whole else None
            except Exception:
                groups[record["group"]] = None
    return [verdict(record["group"], record) for record in records]


# The bytes of an INT32 that a column of a narrower integer uses.
NARROW = {"INT_8": 1, "UINT_8": 1, "INT_16": 2, "UINT_16": 2}


def narrowed(record, column):
    """The values cut to the width of a narrow integer and extended again, as PyArrow reads a stored INT32 out of the type's range."""
    size = NARROW.get(column.converted_type)
    if size is None:
        return record
    signed = column.converted_type.startswith("INT")
    numbers = [int.from_bytes(bytes.fromhex(value)[:size], "little", signed=signed) for value in record["values"]]
    return {**record, "values": [number.to_bytes(4, "little", signed=signed).hex() for number in numbers]}


# What PyArrow's full validation says of a value that its type does not allow. Both readers pass
# values on as they are stored. The other messages are about lengths, offsets, indices, and
# views, of arrays that must not be handed out.
VALUE_RULES = ("Invalid UTF8", "does not fit in precision", "whole number of days", "within the acceptable range", "padding bytes were not all zero", "has inlined prefix")
NAME_REFUSED = "Python takes no field name that is not UTF-8"


def ipc_verdict(damaged, written):
    """What PyArrow says of a damaged IPC file and of the stream that zparq wrote from what it read there:
    invalid when the stream holds arrays that are not valid Arrow (VALUE_RULES aside), refused when
    PyArrow does not take the damaged file itself, else agree or differ, and why.

    Names are not compared, since one in Arrow's C interface ends at a NUL. A file holds its schema
    twice, and PyArrow takes the copy that zparq does not, so a type that differs there is no fault."""
    from equality import difference

    ours, wrong = batches(written)
    if wrong is not None:
        return ["refused" if wrong == NAME_REFUSED else "invalid", wrong]
    theirs, refusal = batches(damaged)
    for number, (left, right) in enumerate(zip(theirs, ours)):
        if left.num_rows != right.num_rows or left.num_columns != right.num_columns:
            return ["differ", f"batch {number}: {left.num_rows} rows of {left.num_columns} columns, zparq {right.num_rows} of {right.num_columns}"]
        for index, pair in enumerate(zip(left.columns, right.columns)):
            found = difference(*pair, exact=True)
            if found and not (found.startswith("type ") and is_file(damaged)):
                return ["differ", f"batch {number} column {index}: {found}"]
    if len(ours) > len(theirs):
        return ["refused", refusal or f"PyArrow reads {len(theirs)} batches, zparq {len(ours)}"]
    return ["agree", ""]


def is_file(path):
    with open(path, "rb") as source:
        return source.read(6) == b"ARROW1"


def batches(path):
    """The batches up to the first that cannot be read, and the error."""
    import pyarrow as pa
    found = []
    try:
        reader = pa.ipc.open_file(pa.memory_map(path)) if is_file(path) else pa.ipc.open_stream(path)
        for index in range(reader.num_record_batches) if is_file(path) else itertools.count():
            batch = reader.get_batch(index) if is_file(path) else reader.read_next_batch()
            for column in batch.columns:
                try:
                    column.validate(full=True)
                except pa.ArrowInvalid as error:
                    if not any(rule in str(error) for rule in VALUE_RULES):
                        raise
            found.append(batch)
    except StopIteration:
        pass
    except UnicodeDecodeError:
        return found, NAME_REFUSED
    except (pa.ArrowException, OSError, ValueError) as error:
        return found, str(error)
    return found, None


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
    import single_thread  # noqa: F401
    while asked := sys.stdin.buffer.readline():
        request = json.loads(asked)
        if "ipc" in request:
            answer = ipc_verdict(*request["ipc"])
        else:
            answer = column_verdicts(request["path"], [json.loads(sys.stdin.buffer.readline().decode("utf-8", "replace")) for _ in range(request["lines"])])
        print(json.dumps(answer), flush=True)
