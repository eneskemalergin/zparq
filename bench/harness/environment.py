"""Host, toolchain, and measured-environment discovery."""

from __future__ import annotations

import argparse
import json
import os
import platform
import socket
from pathlib import Path
from typing import Any

from .constants import BENCH, BUILD_ENV_KEYS, ROOT
from .model import HarnessError, HostInfo
from .process import command_first_line, run_command
from .storage import utc_now


def python_versions(python: Path, env: dict[str, str] | None = None) -> dict[str, Any]:
    code = (
        "import json, sys\n"
        "out = {'python': sys.version.split()[0]}\n"
        "for name in ('pyarrow', 'duckdb'):\n"
        "    try:\n"
        "        module = __import__(name)\n"
        "        out[name] = getattr(module, '__version__', 'unknown')\n"
        "    except Exception:\n"
        "        out[name] = None\n"
        "print(json.dumps(out))\n"
    )
    try:
        result = run_command([str(python), "-c", code], timeout=60, check=True, env=env)
    except HarnessError:
        return {"python": None, "pyarrow": None, "duckdb": None}
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError:
        return {"python": None, "pyarrow": None, "duckdb": None}

def python_package_dir(python: Path, module: str, env: dict[str, str] | None = None) -> Path | None:
    code = f"import pathlib, {module}; print(pathlib.Path({module}.__file__).resolve().parent)"
    try:
        result = run_command([str(python), "-c", code], timeout=30, check=True, env=env)
    except HarnessError:
        return None
    text = result.stdout.strip()
    return Path(text) if text else None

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

def bench_env(args: argparse.Namespace) -> dict[str, str]:
    # Keep the measured environment explicit and stable. Inherited compiler
    # flags, PYTHONPATH, LD_PRELOAD, and similar variables would make runs
    # silently different without appearing in the result identity.
    env: dict[str, str] = {}
    for key in ("PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "TEMP", "TMP", "SHELL"):
        if key in os.environ:
            env[key] = os.environ[key]
    env["LC_ALL"] = "C"
    env["LANG"] = "C"
    env["OMP_NUM_THREADS"] = "1"
    env["OPENBLAS_NUM_THREADS"] = "1"
    env["MKL_NUM_THREADS"] = "1"
    env["ARROW_NUM_THREADS"] = "1"
    env["PYTHONNOUSERSITE"] = "1"
    env["PYTHONHASHSEED"] = "0"
    return env

def build_env(args: argparse.Namespace) -> dict[str, str]:
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "LD_PRELOAD"):
        env.pop(key, None)
    env.update(bench_env(args))
    return env

def build_env_subset(env: dict[str, str]) -> dict[str, str]:
    return {key: env[key] for key in BUILD_ENV_KEYS if key in env}
