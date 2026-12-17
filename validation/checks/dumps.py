"""What zparq and parquet-rs read from a file, as the lines of their dump programs.

Both programs print the same line for the same reading of a leaf in a row group, so equal
readings are equal bytes. A line is parsed only to say what differs.

The outcome of a file, from worst to best: crash (zparq died or hung, never excused), differ
(both read a column, with different values), peer-crash, peer-reject or peer-column-error
(parquet-rs failed where zparq read), zparq-reject:NAME or unsupported:NAME (zparq returned a
named error where parquet-rs read), both-reject, both-column-error, and pass.
"""

from collections.abc import Mapping
import json
import re
import subprocess
import tempfile

# A reader that needs more address space fails at once, zparq with OutOfMemory and
# parquet-rs with an abort. The limit of one byte on core dumps keeps the crash
# reporter away, which a limit of zero does not.
LIMITS = ("prlimit", f"--as={1 << 30}", "--core=1", "--")
LINE = re.compile(rb'\{"group":(\d+),"column":(\d+),"path":')


class Dump(Mapping):
    """A program's lines by group and column, or in `status` and `error` why there are none. They
    stay in a file, since those of a long table are larger than a check may be."""

    def __init__(self, program, *arguments, timeout=60):
        self.status, self.error, self.index = "ok", "", {}
        self.file = tempfile.TemporaryFile(dir="/var/tmp")
        try:
            done = subprocess.run([*LIMITS, str(program), *map(str, arguments)], stdout=self.file, stderr=subprocess.PIPE, timeout=timeout)
        except subprocess.TimeoutExpired:
            self.status, self.error = "crash", f"no end after {timeout} s"
            return
        said = done.stderr.decode("utf-8", "replace").strip()
        if done.returncode < 0 or done.returncode >= 100:
            self.status, self.error = "crash", f"exit {done.returncode}: {said[-500:]}"
        elif done.returncode:
            self.status, self.error = "reject", (said or f"exit {done.returncode}").splitlines()[-1].removeprefix("error: ")
        else:
            self._find_lines()

    def _find_lines(self):
        self.file.seek(0)
        at = 0
        for line in self.file:
            head = LINE.match(line)
            if head is None or not line.endswith(b"}\n"):
                self.status, self.error, self.index = "crash", f"line {len(self.index)} is no column", {}
                return
            self.index[int(head[1]), int(head[2])] = (at, len(line))
            at += len(line)

    def line(self, key):
        at, size = self.index[key]
        self.file.seek(at)
        return self.file.read(size)

    def __getitem__(self, key):
        return json.loads(self.line(key).decode("utf-8", "replace"))

    def __iter__(self):
        return iter(self.index)

    def __len__(self):
        return len(self.index)

    def readable(self):
        """The keys of the columns that were read. No value holds a quote, and a name's quotes are escaped."""
        return [key for key in self.index if b',"error":"' not in self.line(key)]


def difference(ours, theirs):
    """The first thing in which two readings of a column differ, or None."""
    for name in ("path", "max_definition_level", "max_repetition_level", "physical", "rows", "definition_levels", "repetition_levels"):
        if ours[name] != theirs[name]:
            return f"{name} {str(ours[name])[:80]}, not {str(theirs[name])[:80]}"
    for number, (value, other) in enumerate(zip(ours["values"], theirs["values"])):
        if value != other:
            return f"value {number} is {value[:80]}, not {other[:80]}"
    return None if len(ours["values"]) == len(theirs["values"]) else f"{len(ours['values'])} values, not {len(theirs['values'])}"


class Reading:
    """A file as zparq and parquet-rs read it, and the outcome."""

    def __init__(self, zparq, peer):
        self.zparq, self.peer, self.details = zparq, peer, []
        self.outcome = self._outcome()

    def _outcome(self):
        ours, theirs = self.zparq, self.peer
        for name, dump in (("zparq", ours), ("parquet-rs", theirs)):
            if dump.error:
                self.details.append(f"{name}: {dump.error}")
        if ours.status == "crash":
            return "crash"
        if theirs.status == "ok" and ours.status == "reject":
            return f"zparq-reject:{re.split('[: ]', ours.error)[0]}"
        if ours.status == "reject":
            return f"{'both' if theirs.status == 'reject' else 'peer'}-{theirs.status}"
        if theirs.status != "ok":
            refused = {ours[key]["error"] for key in set(ours) - set(ours.readable())}
            return ",".join([f"peer-{theirs.status}", *(f"unsupported:{name}" for name in sorted(refused))])
        parts = set()
        for key in sorted(set(ours) | set(theirs)):
            if key not in ours or key not in theirs:
                self.details.append(f"{place(key)}: only one of them has it")
                return "differ"
            if ours.line(key) == theirs.line(key):
                continue
            column, other = ours[key], theirs[key]
            if "error" in column and "error" in other:
                parts.add("both-column-error")
            elif "error" in column:
                parts.add(f"unsupported:{column['error']}")
                self.details.append(f"{place(key)}: zparq {column['error']}")
            elif "error" in other:
                parts.add("peer-column-error")
                self.details.append(f"{place(key)}: parquet-rs {other['error']}")
            elif found := difference(column, other):
                self.details.append(f"{place(key)}, {'.'.join(column['path'])}: {found}")
                return "differ"
        return ",".join(sorted(parts)) or "pass"


def place(key):
    return f"group {key[0]} column {key[1]}"


def read(zparq, parquet_rs, path, mode="columns", peer=None):
    """The reading of a file. `peer` is parquet-rs's dump of it, when there is one."""
    return Reading(Dump(zparq, path, mode), peer or Dump(parquet_rs, path))
