"""Timing of the reader processes for the real-world checks.

`sampled` runs a process and samples its resident memory while it runs, which
gives its time and its peak; `timed` gives the wall time of a plain run. The
number formats of the checks are here too, so each stage reports alike.
"""

import os
import subprocess
import tempfile
import time

TIMEOUT = 1800


class Sampled:
    def __init__(self, returncode, wall, peak_kib, rss_kib, output):
        self.returncode = returncode
        self.wall = wall
        self.peak_kib = peak_kib
        self.rss_kib = rss_kib
        self.output = output

    def growth_kib(self):
        """The last quarter's highest RSS over the first quarter's highest."""
        quarter = len(self.rss_kib) // 4
        if quarter == 0:
            return 0
        return max(self.rss_kib[-quarter:]) - max(self.rss_kib[:quarter])


def _sample(pid, marker):
    """RSS and high-water mark of PID, or None before it runs MARKER: a forked
    child shows its parent's memory until it execs, and the kernel's rusage
    of a child carries that parent's high-water mark too."""
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as handle:
            if handle.read() != marker:
                return None
        with open(f"/proc/{pid}/status") as handle:
            text = handle.read()
    except FileNotFoundError:
        return None
    fields = {line.split(":")[0]: int(line.split()[1]) for line in text.splitlines() if line.startswith(("VmRSS:", "VmHWM:"))}
    return fields.get("VmRSS", 0), fields.get("VmHWM", 0)


def sampled(argv, interval=0.005, env=None):
    """Runs ARGV with environment ENV (the caller's when None) and samples its RSS
    every INTERVAL seconds once it runs, and more often at first, so that a run of a
    few milliseconds is seen too. The peak is the highest kernel high-water mark
    seen, which only ever rises."""
    start = time.perf_counter()
    marker = b"".join(os.fsencode(part) + b"\0" for part in argv)
    rss, peak, pause = [], 0, interval / 32
    with tempfile.TemporaryFile() as output:
        proc = subprocess.Popen(argv, stdout=output, stderr=subprocess.STDOUT, env=env)
        while True:
            done, status, _ = os.wait4(proc.pid, os.WNOHANG)
            if done:
                break
            sample = _sample(proc.pid, marker)
            if sample:
                rss.append(sample[0])
                peak = max(peak, sample[1])
                pause = min(interval, 2 * pause)
            time.sleep(pause)
        proc.returncode = os.waitstatus_to_exitcode(status)
        wall = time.perf_counter() - start
        output.seek(0)
        text = output.read().decode(errors="replace")
    return Sampled(proc.returncode, wall, max([peak] + rss), rss, text)


def timed(argv, env=None):
    start = time.perf_counter()
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=TIMEOUT, env=env)
    return time.perf_counter() - start, proc


def seconds_text(value):
    """A time in seconds, as the checks print it."""
    return f"{value:.4f}"


def ratio_text(value):
    """A time or memory ratio, as the checks print it."""
    return f"{value:.3f}"
