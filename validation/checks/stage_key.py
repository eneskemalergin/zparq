"""Prints a key of everything a stage of run.sh reads, so a stage that passed is not run again.

    python3 -I stage_key.py --output DIR [--tree PATH]... -- COMMAND...
    python3 -I stage_key.py --selftest

The key covers the command, with the run's own output directory left out of it, and what
the paths in the command hold: the content of a file, the content of each module that a
check imports from its own folder, and the files of a directory. An installed
tool or corpus is named by its installation, whose folder carries a hash of its inputs, so
its files are not read. A built program counts by its code and data, without its symbols and
debug information, so an edit of a comment changes no key. --tree adds the tracked and new files of a source folder, for the
stages that build something.
"""

import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

INSTALLS = "/.local/installs/"
KEPT = Path(__file__).resolve().parents[1] / "zig-out/passed/.programs"


def modules(script: Path, seen: dict) -> None:
    """The content of a check and of each local module it imports, by path."""
    if script in seen:
        return
    text = script.read_bytes()
    seen[script] = text
    for name in re.findall(rb"^\s*(?:from|import)\s+(\w+)", text, re.MULTILINE):
        module = script.with_name(name.decode() + ".py")
        if module.is_file():
            modules(module, seen)


def age(entry: Path) -> float:
    """When a hash was kept, or 0 for one that another stage has just removed."""
    try:
        return entry.stat().st_mtime
    except FileNotFoundError:
        return 0


def program(path: Path) -> str:
    """The hash of a program stripped of symbols and debug information. It is kept beside the
    passes under the program's inode, time, and size, since every stage asks for it."""
    status = path.stat()
    kept = KEPT / f"{status.st_ino}-{status.st_mtime_ns}-{status.st_size}"
    if kept.exists():
        return kept.read_text()
    KEPT.mkdir(parents=True, exist_ok=True)
    fresh = kept.with_name(f".{os.getpid()}")
    subprocess.run(["objcopy", "--strip-all", "--remove-section=.note.gnu.build-id", str(path), str(fresh)], check=True)
    found = hashlib.sha256(fresh.read_bytes()).hexdigest()
    fresh.write_text(found)
    fresh.replace(kept)
    # The names with a dot are the files that stages running beside this one still write.
    for old in sorted(KEPT.glob("[!.]*"), key=age)[:-64]:
        old.unlink(missing_ok=True)
    return found


def describe(path: Path, digest) -> None:
    real = path.resolve()
    if INSTALLS in str(real):
        digest.update(f"installed {real}\n".encode())
    elif real.is_dir():
        for entry in sorted(real.iterdir()):
            digest.update(f"entry {entry.name}\n".encode())
            if entry.is_file():
                describe(entry, digest)
            else:
                digest.update(f"folder {entry.resolve()}\n".encode())
    elif real.suffix == ".py":
        seen: dict = {}
        modules(real, seen)
        for name in sorted(seen):
            digest.update(f"module {name.name} {hashlib.sha256(seen[name]).hexdigest()}\n".encode())
    else:
        with open(real, "rb") as file:
            if file.read(4) == b"\x7fELF":
                digest.update(f"program {program(real)}\n".encode())
                return
            file.seek(0)
            digest.update(f"file {hashlib.file_digest(file, 'sha256').hexdigest()}\n".encode())


def key(output: str, trees: list, command: list) -> str:
    digest = hashlib.sha256()
    for argument in command:
        # Paths stand alone or inside a line of shell.
        for path in re.findall(r"/[^\s'\"|;]+", argument):
            if not path.startswith(output) and Path(path).exists():
                describe(Path(path), digest)
        digest.update(f"argument {argument.replace(output, 'OUTPUT')}\n".encode())
    for tree in trees:
        listed = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", tree], capture_output=True, check=True).stdout
        names = sorted(filter(None, listed.decode().split("\0")))
        if not names:
            raise SystemExit(f"no source file in {tree}")
        for name in names:
            path = Path(name)
            digest.update(f"source {name} {hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else 'gone'}\n".encode())
    return digest.hexdigest()


def selftest() -> int:
    """A change to anything a stage reads must give another key, and another output directory
    must not."""
    with tempfile.TemporaryDirectory() as directory:
        folder = Path(directory)
        (folder / "bin").mkdir()
        files = {"bin/adapter": "machine code\n", "check.py": "import helper\n", "helper.py": "from deeper import x\n", "deeper.py": "x = 1\n", "table.tsv": "a\t1\n", "program": "binary\n"}
        for name, text in files.items():
            (folder / name).write_text(text)

        def now(output="/run/one", more=""):
            command = ["timing_lock () { flock; }", f"{folder}/check.py", "--table", f"{folder}/table.tsv", f"find | xargs '{folder}/program' leaks", f"{folder}/bin", f"{output}/logs", more]
            return key(output, [], command)

        first = now()
        if now("/run/two") != first:
            print("FAIL stage key: another output directory gave another key")
            return 1
        if now(more="--rounds 3") == first:
            print("FAIL stage key: another argument gave the same key")
            return 1
        for name, text in files.items():
            (folder / name).write_text(text + "# changed\n")
            if now() == first:
                print(f"FAIL stage key: a change to {name} gave the same key")
                return 1
            (folder / name).write_text(text)
        if now() != first:
            print("FAIL stage key: the same files gave another key")
            return 1
    print("PASS stage key selftest")
    return 0


def main() -> None:
    if sys.argv[1:] == ["--selftest"]:
        sys.exit(selftest())
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--output", required=True)
    parser.add_argument("--tree", action="append", default=[])
    parser.add_argument("command", nargs="+")
    args = parser.parse_args()
    print(key(args.output, args.tree, args.command))


if __name__ == "__main__":
    main()
