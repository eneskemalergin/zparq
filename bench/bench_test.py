"""Focused checks for the benchmark harness logic.

Run from anywhere:

    python3 bench/bench_test.py

These cover deterministic pure functions and the cache. They do not read the
million-row benchmark data or require zebrac.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import io
import json
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness.cache import Cache
from harness.cases import _auto_case_id, _manifest_cases, discover_cases
from harness.catalog import capabilities, tool_supports
from harness.commands import cmd_gc
from harness.constants import ALL_REDUCTIONS, BENCH, DEFAULT_PYTHON, REDUCTION_INT64
from harness.model import Case, FileStamp, HarnessError, Measurement, Tool
from harness.report import md_table, result_mean_ns
from harness.runner import acceptance_error, compact_metrics, parse_output
from harness.storage import crc32_of, fingerprint_paths, fingerprint_summary, safe_name


def sample_case(**changes):
    case = Case(
        id="sample-int64",
        file=Path("/tmp/sample.parquet"),
        column="int64",
        reduction=REDUCTION_INT64,
        requested_output=None,
        tier="default",
        physical_type="INT64",
        required_codecs=("UNCOMPRESSED",),
        required_encodings=("PLAIN", "RLE"),
        max_repetition_level=0,
        rows=10,
        row_groups=1,
        file_stamp=FileStamp(path="/tmp/sample.parquet", size=100, mtime_ns=1),
    )
    return dataclasses.replace(case, **changes)


def sample_tool(**changes):
    tool = Tool(
        id="native",
        label="native",
        family="pure Zig",
        output="dense_batch",
        capabilities=capabilities(
            codecs={"UNCOMPRESSED", "SNAPPY"},
            encodings={"PLAIN", "RLE", "PLAIN_DICTIONARY", "RLE_DICTIONARY", "BIT_PACKED"},
            physical_types={"INT64", "BYTE_ARRAY", "BOOLEAN", "DOUBLE"},
            columns={"int64", "string", "bool", "float64"},
            reductions=ALL_REDUCTIONS,
        ),
        command_prefix=["/bin/true"],
        binary=None,
        source_paths=[],
    )
    return dataclasses.replace(tool, **changes)


class HarnessTests(unittest.TestCase):
    def test_explicit_manifest_cannot_silently_drop_missing_cases(self):
        args = argparse.Namespace(data_dir=Path.cwd(), manifest=[Path("requested.json")], python=Path(sys.executable), case=[], tier=[])
        entries = [{"file": Path.cwd() / "missing.parquet", "column": "int64"}]
        with patch("harness.cases._manifest_cases", return_value=entries), patch("harness.cases.run_python_json", return_value=[]):
            with self.assertRaisesRegex(HarnessError, "unreadable or missing cases"):
                discover_cases(args)

    def test_missing_reference_and_wrong_results_prevent_timing(self):
        parsed = {"rows": 10, "nulls": 0, "acc": 45}
        self.assertIn("reference unavailable", acceptance_error(sample_case(), [("peer", parsed)], parsed))
        case = sample_case(expected=parsed)
        self.assertIsNone(acceptance_error(case, [], parsed))
        self.assertIn("reference mismatch", acceptance_error(case, [], {**parsed, "nulls": 1}))

    def test_physical_filter_preserves_distinct_representations(self):
        case = sample_case(requested_output="physical_column")
        for representation in ("spaced_leaf", "dense_leaf_levels"):
            self.assertEqual(tool_supports(sample_tool(output=representation), case), [])
        self.assertTrue(tool_supports(sample_tool(output="arrow_array"), case))
        self.assertTrue(tool_supports(sample_tool(output="dense_leaf_levels"), sample_case(requested_output="spaced_leaf")))

    def test_parse_output(self):
        self.assertEqual(
            parse_output("rows=10 nulls=2 acc=18446744073709551615\n"),
            {"rows": 10, "nulls": 2, "acc": 18446744073709551615},
        )
        self.assertIsNone(parse_output("rows=10 nulls=2"))
        self.assertIsNone(parse_output(""))

    def test_capability_match_and_exclusions(self):
        tool = sample_tool()
        case = sample_case()
        self.assertEqual(tool_supports(tool, case), [])
        self.assertIn(
            "unsupported codec(s): ZSTD",
            tool_supports(tool, sample_case(required_codecs=("ZSTD",))),
        )
        self.assertIn(
            "repetition level 1 exceeds 0",
            tool_supports(tool, sample_case(max_repetition_level=1)),
        )
        self.assertIn(
            "unsupported encoding(s): DELTA_BINARY_PACKED",
            tool_supports(
                tool, sample_case(required_encodings=("PLAIN", "DELTA_BINARY_PACKED"))
            ),
        )
        self.assertIn(
            "physical type FLOAT is not supported",
            tool_supports(tool, sample_case(physical_type="FLOAT")),
        )
        self.assertIn(
            "requested output arrow_array is not produced by dense_batch",
            tool_supports(tool, sample_case(requested_output="arrow_array")),
        )

    def test_identity_is_stable_and_sensitive(self):
        measurement = Measurement(
            repeats=3,
            warmup=1,
            min_samples=5,
            max_samples=8,
            duration_ms=2000,
            timer="zebrac",
            timer_version="zebrac 0.6.2",
            env={"OMP_NUM_THREADS": "1"},
        )
        self.assertEqual(crc32_of(measurement.identity()), crc32_of(measurement.identity()))
        changed = dataclasses.replace(measurement, repeats=4)
        self.assertNotEqual(
            crc32_of(measurement.identity()),
            crc32_of(changed.identity()),
        )

    def test_fingerprint_detects_content_change(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            file = root / "source.zig"
            file.write_text("const x = 1;\n", encoding="utf-8")
            first = fingerprint_summary(fingerprint_paths([file]))
            second = fingerprint_summary(fingerprint_paths([file]))
            self.assertEqual(first, second)
            file.write_text("const x = 2;\n", encoding="utf-8")
            third = fingerprint_summary(fingerprint_paths([file]))
            self.assertNotEqual(first, third)

    def test_cache_expected_identity_and_invalidation(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Cache(Path(directory))
            case = sample_case()
            identity = case.identity()
            expected = {"rows": 10, "nulls": 0, "acc": 45, "method": "test"}
            cache.write_expected(case, identity, expected)
            self.assertEqual(cache.read_expected(case, identity), expected)
            self.assertIsNone(cache.read_expected(case, {"other": "identity"}))
            changed = case.identity()
            changed["rows"] = 11
            self.assertIsNone(cache.read_expected(case, changed))

    def test_cache_result_round_trip(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Cache(Path(directory))
            identity = {"case": "x", "tool": "y", "version": 1}
            entry = {
                "status": "ok",
                "state": "fresh",
                "output": "dense_batch",
                "identity_crc": crc32_of(identity),
                "created_at": "2026-10-28T00:00:00Z",
                "parsed": {"rows": 1, "nulls": 0, "acc": 1},
                "raw": None,
                "rss_mean": None,
                "sample_count": 0,
            }
            cache.write_result("x", "y", identity, entry)
            cached = cache.read_result("x", "y", identity)
            self.assertIsNotNone(cached)
            self.assertEqual(cached["parsed"], entry["parsed"])
            self.assertIsNone(cache.read_result("x", "y", {"case": "x", "tool": "y", "version": 2}))

    def test_safe_name_and_table_rendering(self):
        self.assertEqual(safe_name("a/b c"), "a-b-c")
        self.assertEqual(safe_name(""), "unnamed")
        rendered = md_table(["a", "b"], [[1, "x|y"]])
        self.assertIn("x\\|y", rendered)

    def test_result_mean(self):
        self.assertEqual(result_mean_ns({"raw": {"wall_time": {"mean": 1234.5}}}), 1234.5)
        self.assertEqual(result_mean_ns({"metrics": {"wall_time": {"mean": 99.0}}}), 99.0)
        self.assertIsNone(result_mean_ns({"raw": None}))

    def test_compact_metrics_drops_raw_counters(self):
        raw = {
            "sample_count": 3,
            "failed_sample_count": 0,
            "wall_time": {"mean": 10.0, "median": 11.0, "unit": "nanoseconds"},
            "peak_rss": {"mean": 100.0, "unit": "bytes"},
            "instructions": {"mean": 5.0, "unit": "count"},
            "argv": ["tool", "file"],
        }
        metrics = compact_metrics(raw)
        self.assertEqual(metrics["wall_time"]["mean"], 10.0)
        self.assertEqual(metrics["peak_rss"]["mean"], 100.0)
        self.assertNotIn("argv", metrics)
        self.assertEqual(metrics["sample_count"], 3)

    def test_case_identity_tracks_output_not_tier(self):
        case = sample_case(requested_output="arrow_array")
        original = case.identity()
        self.assertEqual(original["requested_output"], "arrow_array")
        tier_only = dataclasses.replace(case, tier="tiny")
        self.assertEqual(original, tier_only.identity())
        different_output = dataclasses.replace(case, requested_output="dense_batch")
        self.assertNotEqual(original, different_output.identity())

    def test_manifest_path_resolution_and_auto_id(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            data.mkdir()
            manifest = root / "cases.json"
            manifest.write_text(
                json.dumps(
                    {
                        "data_dir": "data",
                        "cases": [
                            {"id": "one", "file": "nested/file.parquet", "column": "int64"},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            entries = _manifest_cases(manifest, root / "fallback")
            self.assertEqual(entries[0]["file"], (data / "nested/file.parquet").resolve())
            self.assertEqual(_auto_case_id(Path("/tmp/benches_x.parquet"), "int64", Path("/tmp")), "benches_x-int64")

    def test_discover_cases_end_to_end(self):
        python = DEFAULT_PYTHON
        if not python.exists():
            self.skipTest(f"benchmark Python environment is missing: {python}")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            data.mkdir()
            parquet = data / "tiny.parquet"
            writer = (
                "import sys\n"
                "import pyarrow as pa\n"
                "import pyarrow.parquet as pq\n"
                "table = pa.table({\n"
                "  'int64': pa.array([1, 2, None, 4], pa.int64()),\n"
                "  'float64': pa.array([1.0, 2.0, None, 4.0], pa.float64()),\n"
                "  'string': pa.array(['a', None, 'c', 'd'], pa.string()),\n"
                "  'bool': pa.array([True, False, None, True], pa.bool_()),\n"
                "})\n"
                "pq.write_table(table, sys.argv[1], compression='none', use_dictionary=False)\n"
            )
            subprocess.run(
                [str(python), "-c", writer, str(parquet)],
                check=True,
                capture_output=True,
                text=True,
            )
            manifest = root / "cases.json"
            manifest.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "cases": [
                            {
                                "id": "tiny-int64-arrow",
                                "file": "tiny.parquet",
                                "column": "int64",
                                "tier": "tiny",
                                "output": "arrow_array",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            args = argparse.Namespace(
                data_dir=data,
                manifest=[manifest],
                case=[],
                tier=[],
                python=python,
                discovery_warnings=[],
            )
            cases = discover_cases(args)
            self.assertEqual(len(cases), 1)
            case = cases[0]
            self.assertEqual(case.id, "tiny-int64-arrow")
            self.assertEqual(case.rows, 4)
            self.assertEqual(case.tier, "tiny")
            self.assertEqual(case.requested_output, "arrow_array")
            self.assertEqual(case.file, parquet.resolve())
            self.assertIn("UNCOMPRESSED", case.required_codecs)
            self.assertIn("PLAIN", case.required_encodings)

    def test_gc_keeps_newest_runs_and_rewrites_history(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reports = root / "reports"
            cache = root / "cache"
            reports.mkdir()
            for name in ("20260101T000000Z", "20260102T000000Z", "20260103T000000Z"):
                run = reports / name
                run.mkdir()
                (run / "report.md").write_text("report\n", encoding="utf-8")
                (run / "report.json").write_text("{}", encoding="utf-8")
            history = reports / "history.jsonl"
            history.write_text(
                "\n".join(
                    json.dumps({"run_id": name, "report": f"{name}/report.md"})
                    for name in ("20260101T000000Z", "20260102T000000Z", "20260103T000000Z")
                )
                + "\n",
                encoding="utf-8",
            )
            args = argparse.Namespace(
                report_dir=reports,
                cache_dir=cache,
                no_lock=True,
                keep_runs=1,
                yes=True,
            )
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(cmd_gc(args), 0)
            self.assertFalse((reports / "20260101T000000Z").exists())
            self.assertFalse((reports / "20260102T000000Z").exists())
            self.assertTrue((reports / "20260103T000000Z").exists())
            lines = [json.loads(line) for line in history.read_text().splitlines() if line.strip()]
            self.assertEqual([line["run_id"] for line in lines], ["20260103T000000Z"])


if __name__ == "__main__":
    unittest.main()
