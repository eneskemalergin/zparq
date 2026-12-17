"""Prints a key of all that a stage of run.sh reads, so that a stage that passed is not run again.

    python3 -I stage_key.py --output DIR [--trees "PATH..."] -- COMMAND...

The key covers the command, but for the run's own output folder, and what the paths in it hold: a
file by its content, a folder by the files in it, and a check with all others of its folder. What
is installed counts by its folder, whose name has a hash of its inputs. A built program counts
without its symbols and debug information, so an edit of a comment changes no key. --trees names
folders of the repository, whose tracked and new files count.
"""

import argparse
import functools
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile

INSTALLS = "/.local/installs/"


@functools.cache
def content(path):
    """The hash of a file. A program is stripped first."""
    data = path.read_bytes()
    if data[:4] == b"\x7fELF":
        with tempfile.NamedTemporaryFile(dir="/var/tmp") as stripped:
            subprocess.run(["objcopy", "--strip-all", "--remove-section=.note.gnu.build-id", str(path), stripped.name], check=True)
            data = Path(stripped.name).read_bytes()
    return hashlib.sha256(data).hexdigest()


def describe(path):
    real = path.resolve()
    if INSTALLS in str(real):
        yield f"installed {real}"
    elif real.is_dir():
        for entry in sorted(real.iterdir()):
            if entry.name != "__pycache__":
                yield f"entry {entry.name}"
                yield from describe(entry)
    elif real.suffix == ".py":
        yield from (f"module {module.name} {content(module)}" for module in sorted(real.parent.glob("*.py")))
    else:
        yield f"file {content(real)}"


def key(output, trees, command):
    said = []
    for argument in command:
        if not argument.startswith(output) and argument.startswith("/") and os.path.exists(argument):
            said += describe(Path(argument))
        said.append(f"argument {re.sub(re.escape(output) + '(?=/|$)', 'OUTPUT', argument)}")
    if trees:
        listed = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", *trees], capture_output=True, check=True).stdout
        for name in sorted(filter(None, listed.decode().split("\0"))):
            said.append(f"source {name} {content(Path(name)) if Path(name).is_file() else 'gone'}")
    return hashlib.sha256("\n".join(said).encode()).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--output", required=True)
    parser.add_argument("--trees", default="")
    parser.add_argument("command", nargs="+")
    args = parser.parse_args()
    print(key(args.output, args.trees.split(), args.command))
