"""Host, toolchain, and measured-environment discovery."""

from __future__ import annotations

import os
import platform
import socket
from pathlib import Path
from typing import Any

from .constants import BUILD_ENV_KEYS, MEASURED_PATH, ROOT
from .model import HostInfo
from .process import command_first_line
from .storage import utc_now


def read_first_cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"

def read_meminfo() -> int:
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return 0

def read_governor() -> str | None:
    path = Path("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor")
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return None

def host_info() -> HostInfo:
    uname = platform.uname()
    try:
        load1, load5, load15 = os.getloadavg()
    except OSError:
        load1 = load5 = load15 = 0.0
    return HostInfo(
        hostname=socket.gethostname(),
        platform=platform.platform(),
        kernel=f"{uname.system} {uname.release}",
        cpu_model=read_first_cpu_model(),
        cpu_count=os.cpu_count() or 0,
        memory_bytes=read_meminfo(),
        governor=read_governor(),
        load1=load1,
        load5=load5,
        load15=load15,
        timestamp=utc_now(),
    )

def vcs_info() -> dict[str, Any]:
    git_dir = ROOT / ".git"
    if not git_dir.exists() or not (git_dir / "HEAD").exists():
        return {"kind": "none", "reason": "no usable Git metadata at the repository root"}
    commit = command_first_line(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT)
    status = command_first_line(["git", "status", "--porcelain"], cwd=ROOT)
    if not commit:
        return {"kind": "none", "reason": "Git metadata exists but HEAD is not readable"}
    return {"kind": "git", "commit": commit, "dirty": bool(status)}

def bench_env() -> dict[str, str]:
    """The environment of every measured process, and of the helpers that answer for it.

    It is fixed. Inherited variables (the shell's PATH, HOME, TMPDIR, user
    names, compiler flags, PYTHONPATH, LD_PRELOAD) would change a run without
    changing its identity, so none of them is passed on. Measured commands use
    absolute program paths, so the fixed PATH only needs the system directories.
    """
    return {
        "PATH": MEASURED_PATH,
        "LC_ALL": "C",
        "LANG": "C",
        "OMP_NUM_THREADS": "1",
        "OPENBLAS_NUM_THREADS": "1",
        "MKL_NUM_THREADS": "1",
        "PYTHONNOUSERSITE": "1",
        "PYTHONHASHSEED": "0",
    }

def build_env() -> dict[str, str]:
    """The variables `zig build` reads from the caller, plus the measured settings.

    PATH comes from the caller here, because `zig` may live outside the fixed
    measured PATH.
    """
    env = {key: os.environ[key] for key in BUILD_ENV_KEYS if key in os.environ}
    env.update({key: value for key, value in bench_env().items() if key != "PATH"})
    return env
