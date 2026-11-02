#!/usr/bin/env python3
"""Cached, capability-aware Parquet reader benchmark.

Entry point for the harness package. See bench/README.md.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
