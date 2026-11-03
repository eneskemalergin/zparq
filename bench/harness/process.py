"""Subprocess execution with timeouts and process-group cleanup."""

from __future__ import annotations

import os
import shlex
import signal
import subprocess
from collections.abc import Sequence
from pathlib import Path

from .constants import ROOT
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
