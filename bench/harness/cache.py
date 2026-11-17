"""Build, result, check, and reference cache."""

from __future__ import annotations

import contextlib
import fcntl
import os
from pathlib import Path
from typing import Any

from .constants import CHECKER_VERSION, EXCLUDED_DIR_NAMES, SCHEMA_VERSION
from .model import Case, HarnessError
from .storage import crc32_of, id_dir, read_json, safe_name, utc_now, write_json


def _rmdir_if_empty(path: Path) -> None:
    """Removes PATH only when it is empty; a directory with other contents stays."""
    try:
        path.rmdir()
    except OSError:
        pass


class Cache:
    def __init__(self, root: Path):
        self.root = root
        self.results = root / "results"
        self.expected = root / "expected"
        self.checks = root / "checks"
        self.builds = root / "build"
        self.lock_path = root / ".lock"

    def result_path(self, case_id: str, tool_id: str, identity_crc: str) -> Path:
        return self.results / id_dir(case_id) / id_dir(tool_id) / f"{identity_crc}.json"

    def read_result(self, case_id: str, tool_id: str, identity: dict[str, Any]) -> dict[str, Any] | None:
        path = self.result_path(case_id, tool_id, crc32_of(identity))
        data = read_json(path)
        if not isinstance(data, dict):
            return None
        if data.get("identity") != identity:
            return None
        return data

    def write_result(self, case_id: str, tool_id: str, identity: dict[str, Any], entry: dict[str, Any]) -> None:
        path = self.result_path(case_id, tool_id, crc32_of(identity))
        payload = {"schema_version": SCHEMA_VERSION, "identity": identity, **entry}
        write_json(path, payload)

    def expected_path(self, case: Case, identity: dict[str, Any]) -> Path:
        return self.expected / id_dir(case.id) / f"{crc32_of(identity)}.json"

    def read_expected(self, case: Case, identity: dict[str, Any]) -> dict[str, Any] | None:
        data = read_json(self.expected_path(case, identity))
        if not isinstance(data, dict) or data.get("identity") != identity:
            return None
        return data.get("expected")

    def write_expected(self, case: Case, identity: dict[str, Any], expected: dict[str, Any]) -> None:
        write_json(
            self.expected_path(case, identity),
            {"schema_version": SCHEMA_VERSION, "identity": identity, "expected": expected},
        )

    def check_path(self, case_id: str, tool_id: str, identity: dict[str, Any]) -> Path:
        return self.checks / id_dir(case_id) / id_dir(tool_id) / f"{crc32_of(identity)}.json"

    def read_check(self, case_id: str, tool_id: str, identity: dict[str, Any]) -> dict[str, Any] | None:
        data = read_json(self.check_path(case_id, tool_id, identity))
        if not isinstance(data, dict) or data.get("identity") != identity:
            return None
        return data

    def write_check(self, case_id: str, tool_id: str, identity: dict[str, Any], parsed: dict[str, int]) -> None:
        write_json(
            self.check_path(case_id, tool_id, identity),
            {
                "schema_version": SCHEMA_VERSION,
                "identity": identity,
                "parsed": parsed,
                "created_at": utc_now(),
            },
        )

    def build_path(self, tool_id: str) -> Path:
        return self.builds / f"{safe_name(tool_id)}.json"

    def read_build(self, tool_id: str) -> dict[str, Any] | None:
        data = read_json(self.build_path(tool_id))
        return data if isinstance(data, dict) else None

    def write_build(self, tool_id: str, identity: dict[str, Any], binary: dict[str, Any] | None) -> None:
        write_json(
            self.build_path(tool_id),
            {"schema_version": SCHEMA_VERSION, "identity": identity, "binary": binary, "updated_at": utc_now()},
        )

    def prune_stale(self, build_keys: set[str]) -> int:
        """Delete builds that no current tool produces and entries from another schema or checker version.

        Returns the number of files removed. Call it under the lock.
        """
        removed = 0
        valid_builds = {self.build_path(key).name for key in build_keys}
        if self.builds.exists():
            for path in self.builds.glob("*.json"):
                if path.name not in valid_builds:
                    path.unlink()
                    removed += 1
        for directory in (self.results, self.checks, self.expected):
            if not directory.exists():
                continue
            for path in directory.rglob("*.json"):
                data = read_json(path)
                identity = data.get("identity") if isinstance(data, dict) else None
                current = (
                    isinstance(data, dict)
                    and data.get("schema_version") == SCHEMA_VERSION
                    and isinstance(identity, dict)
                    and identity.get("checker_version") == CHECKER_VERSION
                )
                if not current:
                    path.unlink()
                    removed += 1
        return removed

    def cache_files(self) -> list[Path]:
        """The files the cache wrote: its lock and the plain files under its own directories."""
        files = [self.lock_path] if self.lock_path.is_file() and not self.lock_path.is_symlink() else []
        for directory in (self.results, self.expected, self.checks, self.builds):
            if directory.is_dir():
                files.extend(path for path in sorted(directory.rglob("*")) if path.is_file() and not path.is_symlink())
        return files

    def remove_files(self) -> int:
        """Deletes the cache's files one by one, then the directories they leave empty. Call it under the lock.

        Returns the number of files removed. A directory that still holds something else stays.
        """
        files = self.cache_files()
        for path in files:
            path.unlink()
        for directory in (self.results, self.expected, self.checks, self.builds):
            if directory.is_dir():
                for sub in sorted((p for p in directory.rglob("*") if p.is_dir() and not p.is_symlink()), key=lambda p: len(p.parts), reverse=True):
                    _rmdir_if_empty(sub)
                _rmdir_if_empty(directory)
        _rmdir_if_empty(self.root)
        return len(files)

    @contextlib.contextmanager
    def lock(self, enabled: bool = True):
        if not enabled:
            yield
            return
        self.root.mkdir(parents=True, exist_ok=True)
        handle = self.lock_path.open("a+")
        try:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise HarnessError(f"another benchmark run holds {self.lock_path}") from error
            yield
        finally:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            finally:
                handle.close()

    def inventory(self) -> dict[str, Any]:
        def count_and_bytes(path: Path) -> tuple[int, int]:
            if not path.exists():
                return 0, 0
            count = 0
            total = 0
            for root, dirs, files in os.walk(path):
                dirs[:] = [d for d in dirs if d not in EXCLUDED_DIR_NAMES]
                for name in files:
                    candidate = Path(root) / name
                    try:
                        total += candidate.stat().st_size
                        count += 1
                    except OSError:
                        pass
            return count, total

        files, size = count_and_bytes(self.root)
        return {"path": str(self.root), "files": files, "bytes": size}
