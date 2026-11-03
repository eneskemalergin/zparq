"""Runs a zarrow or peer dump under a time limit, whole or line by line.

A whole run returns its output once it exits. A streamed run is read one JSON
record at a time, so a stream of a large file is never held in memory; a run
that outlives its time limit is killed, and its reader then sees the end of
the output.
"""

from contextlib import contextmanager
import json
import subprocess
import threading

# The longest line a dump may write. A record is one column batch or one
# repeated record; anything longer is a damaged or oversized dump.
LINE_LIMIT = 8 * 1024 * 1024


def capture(argv, timeout, check=False):
    """Runs argv to completion. Its stdout and stderr are bytes."""
    return subprocess.run([str(part) for part in argv], capture_output=True, timeout=timeout, check=check)


@contextmanager
def streamed(argv, timeout):
    """Starts argv with its stdout piped, and kills it when `timeout` seconds pass."""
    process = subprocess.Popen([str(part) for part in argv], stdout=subprocess.PIPE, text=True)
    timer = threading.Timer(timeout, process.kill)
    timer.start()
    try:
        yield process
    finally:
        timer.cancel()
        if process.poll() is None:
            process.kill()
        process.wait()
        process.stdout.close()


def read_record(process):
    """The next JSON record of a streamed dump; a line that is cut short or too long is an error."""
    line = process.stdout.readline(LINE_LIMIT)
    if not line.endswith("\n"):
        raise ValueError("missing or oversized dump record")
    return json.loads(line)
