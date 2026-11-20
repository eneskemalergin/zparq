"""Subprocess execution with timeouts and process-group cleanup."""

from __future__ import annotations

import contextlib
import fcntl
import os
import shlex
import signal
import subprocess
import time
from collections.abc import Iterator, Sequence
from pathlib import Path

from .constants import ROOT, TIMING_LOCK_WAIT_S
from .model import HarnessError


def run_command(
    command: Sequence[str | Path],
    *,
    cwd: Path = ROOT,
    env: dict[str, str] | None = None,
    timeout: float = 600,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    argv = [str(part) for part in command]
    try:
        process = subprocess.Popen(
            argv,
            cwd=str(cwd),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
    except FileNotFoundError as error:
        raise HarnessError(f"command not found: {argv[0]}") from error
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        stdout, stderr = process.communicate()
        raise HarnessError(f"timeout after {timeout:.0f}s: {shlex.join(argv)}") from error
    except BaseException:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        raise
    result = subprocess.CompletedProcess(argv, process.returncode, stdout or "", stderr or "")
    if check and result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise HarnessError(f"command failed ({result.returncode}): {shlex.join(argv)}\n{detail[-2000:]}")
    return result

@contextlib.contextmanager
def timing_lock(path: Path, wait_s: float = TIMING_LOCK_WAIT_S) -> Iterator[None]:
    """Holds the flock on PATH while the block runs, the lock that flock(1) takes in
    validation/run.sh. Waits at most WAIT_S seconds for it, then raises HarnessError
    naming the lock. The descriptor is not inherited, so a child never keeps it."""
    with path.open("a+") as handle:
        deadline = time.monotonic() + wait_s
        while True:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise HarnessError(
                        f"the timing lock {path} stayed busy for {wait_s:.0f} s; another timing run holds it"
                    ) from None
                time.sleep(min(1.0, left))
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


_VERSION_MEMO: dict[tuple[str, ...], str] = {}


def command_first_line(
    command: Sequence[str | Path],
    *,
    cwd: Path = ROOT,
    env: dict[str, str] | None = None,
    memo: bool = False,
) -> str:
    """The first output line of a command. With memo, a version query runs once per process; its answer does not depend on cwd."""
    key = tuple(str(part) for part in command)
    if memo and key in _VERSION_MEMO:
        return _VERSION_MEMO[key]
    try:
        result = run_command(command, cwd=cwd, env=env, timeout=30, check=True)
    except HarnessError:
        return ""
    text = (result.stdout or result.stderr or "").strip()
    line = text.splitlines()[0] if text else ""
    if memo:
        _VERSION_MEMO[key] = line
    return line
