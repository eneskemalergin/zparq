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
import fcntl
import io
import json
import os
import shlex
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import cases as cases_module
from harness.cache import Cache
from harness.cases import (
    GENERATOR,
    _auto_case_id,
    _manifest_cases,
    check_identity,
    data_stamp,
    discover_cases,
    expected_identity,
    generate_inputs,
)
from harness.catalog import capabilities, make_tools, tool_supports
from harness.cli import build_parser
from harness.commands import cmd_gc
from harness.constants import (
    ALL_REDUCTIONS,
    BENCH,
    CHECKER_VERSION,
    DEFAULT_PYTHON,
    MEASURED_PATH,
    REDUCTION_INT64,
    SCHEMA_VERSION,
    STANDARD_CODECS,
    STANDARD_ENCODINGS,
    ZPARQ_LAUNCHER,
)
from harness.environment import bench_env, build_env
from harness.model import Case, DataStamp, HarnessError, HostInfo, Measurement, Tool
from harness.report import md_table, per_scan_baseline_id, render_case_section, result_mean_ns
from harness.runner import acceptance_error, compact_metrics, parse_output
from harness.storage import crc32_of, fingerprint_paths, fingerprint_summary, parquet_footer_crc32, read_history, safe_name

WRITER_SCRIPT = (
    "import json, sys\n"
    "import pyarrow as pa\n"
    "import pyarrow.parquet as pq\n"
    "spec = json.loads(sys.argv[2])\n"
    "table = pa.table({name: pa.array(values, getattr(pa, kind)()) for name, (kind, values) in spec.items()})\n"
    "pq.write_table(table, sys.argv[1], compression='none', use_dictionary=False)\n"
)

# Stands in for zebrac: writes one result per command, in reverse order, with
# the argv that a real run would report. STUB_MODE=wrong-argv changes the first
# argv so that the harness must reject the batch; STUB_MODE=few-samples
# reports one sample per command.
ZEBRAC_STUB_BODY = r"""
import json, os, shlex, sys
argv = sys.argv[1:]
if argv == ["--version"]:
    print("zebrac stub 0.0")
    raise SystemExit(0)
separator = argv.index("--")
options = argv[:separator]
if "STUB_LOG" in os.environ:
    with open(os.environ["STUB_LOG"], "w", encoding="utf-8") as handle:
        json.dump(options, handle)
out_path = options[options.index("--json") + 1]
results = []
for command in argv[separator + 1:]:
    words = shlex.split(command)
    if os.environ.get("STUB_MODE") == "wrong-argv" and not results:
        words = ["/bin/false"]
    samples = 1 if os.environ.get("STUB_MODE") == "few-samples" else 3
    results.append({
        "command": command,
        "argv": words,
        "sample_count": samples,
        "failed_sample_count": 0,
        "wall_time": {"mean": 1000.0, "median": 990.0, "min": 900.0, "std_dev": 50.0, "unit": "nanoseconds"},
    })
results.reverse()
with open(out_path, "w", encoding="utf-8") as handle:
    json.dump({"results": results}, handle)
"""

# Writes the scan inputs at a small size, in place of the 2**20-row files.
GENERATE_SMALL_SCRIPT = (
    "import sys\n"
    "sys.path.insert(0, sys.argv[2])\n"
    "import generate\n"
    "generate.write_dataset(sys.argv[1], 1024)\n"
)


def write_parquet(python, path, spec):
    """Write a Parquet file; spec maps a column name to [pyarrow type name, values]."""
    subprocess.run(
        [str(python), "-c", WRITER_SCRIPT, str(path), json.dumps(spec)],
        check=True,
        capture_output=True,
        text=True,
    )


def sample_host():
    return HostInfo(
        hostname="host",
        platform="platform",
        kernel="kernel",
        cpu_model="cpu",
        cpu_count=1,
        memory_bytes=1,
        governor=None,
        load1=0.0,
        load5=0.0,
        load15=0.0,
        timestamp="2026-11-23T00:00:00Z",
    )


def sample_case(**changes):
    case = Case(
        id="sample-int64",
        file=Path("/nonexistent/sample.parquet"),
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
        file_stamp=DataStamp(path="/nonexistent/sample.parquet", size=100, footer_crc32="00000000"),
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
        probe = {"versions": {}, "metadata": []}
        with patch("harness.cases._manifest_cases", return_value=entries), patch("harness.cases.run_python_json", return_value=probe):
            with self.assertRaisesRegex(HarnessError, "unreadable or missing cases"):
                discover_cases(args)

    def test_missing_reference_and_wrong_results_prevent_timing(self):
        parsed = {"rows": 10, "nulls": 0, "acc": 45}
        self.assertIn("reference unavailable", acceptance_error(sample_case(), parsed))
        case = sample_case(expected=parsed)
        self.assertIsNone(acceptance_error(case, parsed))
        self.assertIn("reference mismatch", acceptance_error(case, {**parsed, "nulls": 1}))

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

    def test_manifest_exclusion_names_the_tool_and_its_reason(self):
        from harness.catalog import assign_eligibility

        tool = sample_tool()
        case = sample_case()
        case.exclude = {tool.id: "wrong sums on this file"}
        assign_eligibility([case], [tool])
        self.assertEqual(case.eligible, [])
        self.assertEqual(case.excluded, [{"tool": tool.id, "reasons": ["wrong sums on this file"]}])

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
            self.assertEqual(
                _auto_case_id(Path("/nonexistent/benches_x.parquet"), "int64", Path("/nonexistent")),
                "benches_x-int64",
            )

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
                python=DEFAULT_PYTHON,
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

    def test_gc_refuses_a_symlink_in_a_run_and_removes_nothing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reports = root / "reports"
            run = reports / "20260101T000000Z"
            run.mkdir(parents=True)
            (run / "report.json").write_text("{}", encoding="utf-8")
            newer = reports / "20260102T000000Z"
            newer.mkdir()
            (newer / "report.json").write_text("{}", encoding="utf-8")
            outside = root / "outside.txt"
            outside.write_text("keep\n", encoding="utf-8")
            (run / "link").symlink_to(outside)
            args = argparse.Namespace(report_dir=reports, cache_dir=root / "cache", python=DEFAULT_PYTHON, no_lock=True, keep_runs=1, yes=True)
            with contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(HarnessError):
                    cmd_gc(args)
            self.assertTrue((run / "report.json").exists())
            self.assertTrue((run / "link").is_symlink())
            self.assertEqual(outside.read_text(encoding="utf-8"), "keep\n")

    def test_clean_removes_only_the_files_the_cache_wrote(self):
        from harness.commands import cmd_clean

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache = root / "cache"
            (cache / "results").mkdir(parents=True)
            (cache / "results" / "entry.json").write_text("{}", encoding="utf-8")
            (cache / "build").mkdir()
            (cache / "build" / "tool.json").write_text("{}", encoding="utf-8")
            (cache / "notes.txt").write_text("not the cache's\n", encoding="utf-8")
            args = argparse.Namespace(cache_dir=cache, yes=True)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(cmd_clean(args), 0)
            self.assertFalse((cache / "results").exists())
            self.assertFalse((cache / "build").exists())
            self.assertFalse((cache / "results" / "entry.json").exists())
            self.assertTrue((cache / "notes.txt").exists())

    def test_cached_timing_is_checked_against_current_reference(self):
        from harness.runner import cached_result_error

        parsed = {"rows": 10, "nulls": 0, "acc": 45}
        self.assertIsNone(cached_result_error(sample_case(expected=parsed), {"parsed": dict(parsed)}))
        self.assertIn(
            "reference mismatch",
            cached_result_error(sample_case(expected=parsed), {"parsed": {**parsed, "acc": 46}}),
        )
        self.assertIn(
            "reference unavailable",
            cached_result_error(sample_case(), {"parsed": dict(parsed)}),
        )

    def test_reference_identity_covers_reduction_scripts(self):
        original = expected_identity(sample_case(), "23.0")
        changed = cases_module.PYARROW_EXPECTED_SCRIPT + "\n# reduction changed\n"
        with patch.object(cases_module, "PYARROW_EXPECTED_SCRIPT", changed):
            self.assertNotEqual(original, expected_identity(sample_case(), "23.0"))

    def test_check_identity_depends_on_timing_repeats(self):
        case = sample_case(expected={"rows": 10, "nulls": 0, "acc": 45, "method": "test"})
        self.assertNotEqual(
            check_identity(case, sample_tool(), sample_host(), 1),
            check_identity(case, sample_tool(), sample_host(), 3),
        )

    def test_dry_run_plans_missing_binary_as_build(self):
        from harness.runner import prepare_tools

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tool = sample_tool(
                id="native-scan",
                build_cmd=["/bin/true"],
                build_key="native",
                build_cwd=root,
                binary=root / "missing-binary",
            )
            args = argparse.Namespace(python_versions={}, rebuild=False, no_build=False, build_timeout=30)
            prepare_tools([tool], args, Cache(root / "cache"), {}, {}, dry_run=True)
            self.assertEqual(tool.build_status, "would-build")

    def test_ratios_compare_only_fresh_rows_of_one_batch(self):
        case = sample_case()
        results = [
            {
                "case": case.id,
                "tool": "fresh-tool",
                "status": "ok",
                "state": "fresh",
                "output": "dense_batch",
                "metrics": {"wall_time": {"mean": 100.0}},
                "sample_count": 5,
            },
            {
                "case": case.id,
                "tool": "cached-tool",
                "status": "ok",
                "state": "cached",
                "created_at": "2026-11-01T00:00:00Z",
                "output": "dense_batch",
                "metrics": {"wall_time": {"mean": 50.0}},
                "sample_count": 5,
            },
        ]
        text = "\n".join(render_case_section(case, {}, results, {}))
        rows = [
            [cell.strip() for cell in line.strip().strip("|").split("|")]
            for line in text.splitlines()
            if line.startswith("|")
        ]
        header, body = rows[0], rows[2:]
        column = header.index("vs group")
        by_tool = {row[0]: row for row in body}
        self.assertEqual(by_tool["fresh-tool"][column], "0%")
        self.assertEqual(by_tool["cached-tool"][column], "-")

    def test_bench_env_leaves_no_inert_thread_setting(self):
        from harness.environment import bench_env

        env = bench_env()
        self.assertNotIn("ARROW_NUM_THREADS", env)
        self.assertEqual(env["OMP_NUM_THREADS"], "1")

    def test_missing_inputs_are_generated_with_the_pinned_python(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory) / "data"

            def write_small_inputs(args):
                subprocess.run(
                    [str(DEFAULT_PYTHON), "-c", GENERATE_SMALL_SCRIPT, str(args.data_dir), str(BENCH)],
                    check=True,
                    capture_output=True,
                    text=True,
                )

            args = argparse.Namespace(data_dir=data, manifest=[], case=[], tier=[], python=DEFAULT_PYTHON)
            with patch("harness.cases.generate_inputs", side_effect=write_small_inputs) as generator:
                cases = discover_cases(args)
            generator.assert_called_once()
            # Five variants, four columns each.
            self.assertEqual(len(cases), 20)
            self.assertTrue(all(case.file.is_relative_to(data) for case in cases))

    def test_generate_inputs_runs_the_generator_with_the_pinned_python(self):
        args = argparse.Namespace(data_dir=Path("/nonexistent/data"), python=DEFAULT_PYTHON, helper_timeout=30)
        with patch("harness.cases.run_command") as run, contextlib.redirect_stderr(io.StringIO()):
            generate_inputs(args)
        command = run.call_args.args[0]
        self.assertEqual(command[0], str(DEFAULT_PYTHON))
        self.assertEqual(command[1], str(GENERATOR))
        self.assertEqual(command[2:], ["--data-dir", "/nonexistent/data"])

    def test_regenerated_identical_bytes_keep_case_identity(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory)
            generate = [str(DEFAULT_PYTHON), "-c", GENERATE_SMALL_SCRIPT, str(data), str(BENCH)]
            subprocess.run(generate, check=True, capture_output=True, text=True)
            file = data / "pyarrow" / "v1" / "benches_1024.parquet"
            first = data_stamp(file)
            mtime = file.stat().st_mtime_ns
            second = subprocess.run(generate, check=True, capture_output=True, text=True)
            # The generator leaves identical bytes alone, so the file keeps its mtime.
            self.assertIn(f"unchanged {file}", second.stdout)
            self.assertEqual(file.stat().st_mtime_ns, mtime)
            self.assertEqual(data_stamp(file), first)
            # A touch changes no identity: the mtime is not part of it.
            os.utime(file, ns=(mtime + 10**9, mtime + 10**9))
            self.assertEqual(data_stamp(file), first)

    def test_footer_identity_changes_with_the_file(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "tiny.parquet"
            write_parquet(DEFAULT_PYTHON, file, {"int64": ["int64", [1, 2, 3]]})
            before = data_stamp(file)
            write_parquet(DEFAULT_PYTHON, file, {"int64": ["int64", [1, 2, 4]]})
            self.assertNotEqual(data_stamp(file).footer_crc32, before.footer_crc32)

    def test_footer_crc_rejects_a_file_that_is_not_parquet(self):
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "text.parquet"
            file.write_bytes(b"not a parquet file at all, just text")
            with self.assertRaisesRegex(HarnessError, "not a Parquet file"):
                parquet_footer_crc32(file)

    def test_float_reference_sums_bit_patterns_in_any_order(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        values = [0.1, -2.75, None, 1e-310, 3.0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            forward = root / "forward.parquet"
            write_parquet(DEFAULT_PYTHON, forward, {"float64": ["float64", values]})
            reverse = root / "reverse.parquet"
            write_parquet(DEFAULT_PYTHON, reverse, {"float64": ["float64", list(reversed(values))]})
            payload = {
                "files": [
                    {
                        "file": str(path),
                        "cases": [{"id": name, "column": "float64", "reduction": "sum_f64_bit_patterns"}],
                    }
                    for name, path in (("forward", forward), ("reverse", reverse))
                ]
            }
            result = subprocess.run(
                [str(DEFAULT_PYTHON), "-c", cases_module.PYARROW_EXPECTED_SCRIPT, json.dumps(payload)],
                check=True,
                capture_output=True,
                text=True,
            )
            entries = {entry["id"]: entry for entry in json.loads(result.stdout)["results"]}
            patterns = [struct.unpack("<Q", struct.pack("<d", value))[0] for value in values if value is not None]
            want = sum(patterns) % (1 << 64)
            self.assertEqual(entries["forward"]["expected"]["acc"], want)
            self.assertEqual(entries["reverse"]["expected"]["acc"], want)
            self.assertEqual(entries["forward"]["expected"]["nulls"], 1)

    def test_float_reference_wraps_bit_pattern_sum_modulo_2_to_64(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "negative.parquet"
            write_parquet(DEFAULT_PYTHON, file, {"float64": ["float64", [-1.0, -1.0, -1.0]]})
            payload = {
                "files": [
                    {
                        "file": str(file),
                        "cases": [{"id": "negative", "column": "float64", "reduction": "sum_f64_bit_patterns"}],
                    }
                ]
            }
            result = subprocess.run(
                [str(DEFAULT_PYTHON), "-c", cases_module.PYARROW_EXPECTED_SCRIPT, json.dumps(payload)],
                check=True,
                capture_output=True,
                text=True,
            )
            entry = json.loads(result.stdout)["results"][0]
            # -1.0 is 0xBFF0000000000000. Three of them sum past 2**64, so the sum wraps to 0x3FD0000000000000.
            self.assertEqual(entry["expected"]["acc"], 0x3FD0000000000000)

    def test_zebrac_results_are_paired_by_command_and_checked_argv(self):
        from harness.runner import run_zebrac

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stub = root / "zebrac-stub"
            stub.write_text("#!" + sys.executable + "\n" + ZEBRAC_STUB_BODY, encoding="utf-8")
            stub.chmod(0o755)
            case = sample_case(file=root / "sample.parquet")
            tools = [
                sample_tool(id="first", command_prefix=["/bin/true"]),
                sample_tool(id="second", command_prefix=["/bin/false"]),
            ]
            measurement = Measurement(
                repeats=3,
                warmup=1,
                min_samples=5,
                max_samples=8,
                duration_ms=2000,
                timer="zebrac",
                timer_version="zebrac 0.6.2",
                env={},
            )
            args = argparse.Namespace(zebrac=str(stub), timeout=30)
            log = root / "options.json"
            expected_commands = [shlex.join(tool.command_for(case, 3)) for tool in tools]

            raw, error = run_zebrac(
                case, tools, measurement, root / "raw.json", {"STUB_LOG": str(log)}, args
            )
            self.assertIsNone(error)
            self.assertEqual([result["command"] for result in raw["results"]], expected_commands)
            self.assertIn("--allow-failures", json.loads(log.read_text(encoding="utf-8")))

            raw, error = run_zebrac(
                case,
                tools,
                measurement,
                root / "raw-wrong.json",
                {"STUB_LOG": str(log), "STUB_MODE": "wrong-argv"},
                args,
            )
            self.assertIsNone(raw)
            self.assertIn("argv", error["error"])

    def test_usage_error_raises_without_writing_a_report(self):
        from harness.run import cmd_run

        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            data.mkdir()
            write_parquet(
                DEFAULT_PYTHON,
                data / "benches_tiny.parquet",
                {
                    "int64": ["int64", [1, 2, None, 4]],
                    "float64": ["float64", [1.0, 2.0, None, 4.0]],
                    "string": ["string", ["a", None, "c", "d"]],
                    "bool": ["bool_", [True, False, None, True]],
                },
            )
            reports = root / "reports"
            args = run_namespace(root, data, "zebrac", case=["no-such-case"], check_only=True, no_build=True)
            with self.assertRaisesRegex(HarnessError, "no cases matched"):
                with contextlib.redirect_stdout(io.StringIO()):
                    cmd_run(args)
            self.assertEqual(list(reports.iterdir()) if reports.exists() else [], [])

    def test_cache_prune_removes_only_stale_entries(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Cache(Path(directory))
            current = {"case": "c", "checker_version": CHECKER_VERSION}
            stale = {"case": "c", "checker_version": CHECKER_VERSION - 1}
            cache.write_result("c", "t", current, {"parsed": {"rows": 1, "nulls": 0, "acc": 1}})
            cache.write_result("c", "t", stale, {"parsed": {"rows": 1, "nulls": 0, "acc": 1}})
            cache.write_build("zparq", {"tool": "zparq"}, None)
            cache.write_build("retired", {"tool": "retired"}, None)
            self.assertEqual(cache.prune_stale({"zparq"}), 2)
            self.assertIsNotNone(cache.read_result("c", "t", current))
            self.assertIsNone(cache.read_result("c", "t", stale))
            self.assertIsNotNone(cache.read_build("zparq"))
            self.assertIsNone(cache.read_build("retired"))

    def test_measured_environment_is_fixed(self):
        env = bench_env()
        self.assertEqual(env["PATH"], MEASURED_PATH)
        for key in ("HOME", "USER", "LOGNAME", "TMPDIR", "TEMP", "TMP", "SHELL"):
            self.assertNotIn(key, env)
        with patch.dict(os.environ, {"PATH": "/elsewhere", "HOME": "/home/other"}):
            self.assertEqual(bench_env(), env)
            # The build keeps the caller's PATH, because zig may live outside the measured one.
            self.assertEqual(build_env()["PATH"], "/elsewhere")

    def test_cli_options_belong_to_their_command(self):
        parser = build_parser()
        with contextlib.redirect_stderr(io.StringIO()):
            for argv in (
                ["gc", "--tool", "zparq"],
                ["clean", "--case", "x"],
                ["run", "--no-lock"],
                ["build"],
            ):
                with self.assertRaises(SystemExit):
                    parser.parse_args(argv)
        self.assertTrue(parser.parse_args(["run", "--build-only"]).build_only)

    def test_zparq_modes_share_one_build(self):
        tools = make_tools(argparse.Namespace(python=DEFAULT_PYTHON))
        modes = [tool for tool in tools if tool.build_key == "zparq"]
        self.assertEqual(len(modes), 8)
        self.assertEqual({tool.binary for tool in modes}, {modes[0].binary})
        self.assertEqual(len({tuple(tool.command_prefix) for tool in modes}), 8)

    def test_headline_zparq_row_counts_booleans_packed(self):
        by_id = {tool.id: tool for tool in make_tools(argparse.Namespace(python=DEFAULT_PYTHON))}
        flags = by_id["zparq"].command_prefix
        self.assertEqual(flags[flags.index("--bool-reduce") + 1], "packed")

    def test_record_cases_are_served_by_record_tools_only(self):
        by_id = {tool.id: tool for tool in make_tools(argparse.Namespace(python=DEFAULT_PYTHON))}
        record_case = sample_case(
            column="int64,string",
            reduction="record_fields",
            physical_type="INT64,BYTE_ARRAY",
            required_encodings=("PLAIN",),
        )
        self.assertEqual(tool_supports(by_id["zparq-records"], record_case), [])
        self.assertEqual(tool_supports(by_id["arrow-cpp-batches-records"], record_case), [])
        self.assertTrue(tool_supports(by_id["zparq"], record_case))
        self.assertTrue(tool_supports(by_id["zparq-records"], sample_case()))
        self.assertIn(
            "scanner column string requires BYTE_ARRAY",
            tool_supports(by_id["zparq-records"], sample_case(column="int64,string", reduction="record_fields", physical_type="INT64,INT64")),
        )

    def test_record_reference_sums_fields_like_the_scanners(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "records.parquet"
            write_parquet(
                DEFAULT_PYTHON,
                file,
                {"int64": ["int64", [1, 2, None, 4]], "string": ["string", ["a", None, "cc", "d"]]},
            )
            payload = {
                "files": [
                    {
                        "file": str(file),
                        "cases": [{"id": "records", "column": "int64,string", "reduction": "record_fields"}],
                    }
                ]
            }
            result = subprocess.run(
                [str(DEFAULT_PYTHON), "-c", cases_module.PYARROW_EXPECTED_SCRIPT, json.dumps(payload)],
                check=True,
                capture_output=True,
                text=True,
            )
            expected = json.loads(result.stdout)["results"][0]["expected"]
            # Nulls of both fields: 1 + 1. Integers 1 + 2 + 4, and UTF-8 bytes of "a", "cc", "d": 1 + 2 + 1.
            self.assertEqual((expected["rows"], expected["nulls"], expected["acc"]), (4, 2, 11))

    def test_record_reference_adds_float_bit_patterns_to_the_integer_sum(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "records.parquet"
            floats = [0.1, None, -2.5, 8.0]
            write_parquet(
                DEFAULT_PYTHON,
                file,
                {"int64": ["int64", [1, 2, None, 4]], "float64": ["float64", floats]},
            )
            payload = {
                "files": [
                    {
                        "file": str(file),
                        "cases": [{"id": "records", "column": "int64,float64", "reduction": "record_fields"}],
                    }
                ]
            }
            result = subprocess.run(
                [str(DEFAULT_PYTHON), "-c", cases_module.PYARROW_EXPECTED_SCRIPT, json.dumps(payload)],
                check=True,
                capture_output=True,
                text=True,
            )
            expected = json.loads(result.stdout)["results"][0]["expected"]
            patterns = [struct.unpack("<Q", struct.pack("<d", value))[0] for value in floats if value is not None]
            self.assertEqual(expected["nulls"], 2)
            self.assertEqual(expected["acc"], (7 + sum(patterns)) % (1 << 64))

    def run_reference(self, file, cases):
        payload = {"files": [{"file": str(file), "cases": cases}]}
        result = subprocess.run(
            [str(DEFAULT_PYTHON), "-c", cases_module.PYARROW_EXPECTED_SCRIPT, json.dumps(payload)],
            check=True,
            capture_output=True,
            text=True,
        )
        return {entry["id"]: entry for entry in json.loads(result.stdout)["results"]}

    def test_record_reference_widens_integers_and_sums_byte_lengths(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "wide.parquet"
            write_parquet(
                DEFAULT_PYTHON,
                file,
                {
                    "int16": ["int16", [1, -2, None, 4]],
                    "uint16": ["uint16", [65535, 0, 7, None]],
                    "int32": ["int32", [10, None, -20, 30]],
                    "binary": ["binary", ["ab", "", None, "cde"]],
                },
            )
            results = self.run_reference(
                file,
                [{"id": "wide", "column": "int16,uint16,int32,binary", "reduction": "record_fields"}],
            )
            expected = results["wide"]["expected"]
            # Nulls: one per field. Integers 1 - 2 + 4, 65535 + 7, and 10 - 20 + 30; byte lengths 2 + 0 + 3.
            self.assertEqual((expected["rows"], expected["nulls"]), (4, 4))
            self.assertEqual(expected["acc"], (3 + 65542 + 20 + 5) % (1 << 64))

    def test_bytes_reference_sums_every_byte_of_non_null_values(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "bytes.parquet"
            write_parquet(DEFAULT_PYTHON, file, {"text": ["string", ["ab", None, "é"]]})
            results = self.run_reference(
                file,
                [{"id": "bytes", "column": "text", "reduction": "bytes_sum_mod64"}],
            )
            expected = results["bytes"]["expected"]
            # 'a' and 'b' are 97 and 98; U+00E9 is the two UTF-8 bytes 0xC3 0xA9, which are 195 and 169.
            self.assertEqual((expected["rows"], expected["nulls"], expected["acc"]), (3, 1, 97 + 98 + 195 + 169))

    def test_bytes_reference_sums_long_values_exactly(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "long.parquet"
            # Four values of 512 characters, each two UTF-8 bytes 0xC3 0xBF (U+00FF): 1024 bytes per value.
            value = "ÿ" * 512
            write_parquet(DEFAULT_PYTHON, file, {"text": ["string", [value] * 4]})
            results = self.run_reference(file, [{"id": "long", "column": "text", "reduction": "bytes_sum_mod64"}])
            self.assertEqual(results["long"]["expected"]["acc"], 4 * 512 * (0xC3 + 0xBF))

    def test_bytes_reduction_is_passed_as_a_flag_only_when_requested(self):
        by_id = {tool.id: tool for tool in make_tools(argparse.Namespace(python=DEFAULT_PYTHON))}
        bytes_case = sample_case(column="Title", reduction="bytes_sum_mod64", physical_type="BYTE_ARRAY")
        self.assertEqual(
            by_id["zparq"].command_for(bytes_case, 3)[-5:],
            ["--reduction", "bytes_sum_mod64", str(bytes_case.file), "Title", "3"],
        )
        plain = sample_case()
        self.assertEqual(by_id["zparq"].command_for(plain, 3), [*by_id["zparq"].command_prefix, str(plain.file), "int64", "3"])

    def test_bytes_reduction_is_offered_by_every_reader_with_a_byte_path(self):
        by_id = {tool.id: tool for tool in make_tools(argparse.Namespace(python=DEFAULT_PYTHON))}
        bytes_case = sample_case(column="Title", reduction="bytes_sum_mod64", physical_type="BYTE_ARRAY")
        for tool_id in ("zparq", "zparq-arrow", "arrow-cpp", "arrow-cpp-batches", "parquet-rs", "parquet-glib", "zig-parquet", "pyarrow"):
            self.assertEqual(tool_supports(by_id[tool_id], bytes_case), [], tool_id)
        self.assertIn("reduction bytes_sum_mod64 is not supported", " ".join(tool_supports(by_id["duckdb"], bytes_case)))

    def test_columns_outside_the_standard_four_are_read_by_type(self):
        by_id = {tool.id: tool for tool in make_tools(argparse.Namespace(python=DEFAULT_PYTHON))}
        fare = sample_case(column="fare_amount", reduction="sum_f64_bit_patterns", physical_type="DOUBLE")
        self.assertEqual(tool_supports(by_id["zparq"], fare), [])
        self.assertEqual(tool_supports(by_id["parquet-glib"], fare), [])
        # DuckDB's SQL names the four standard columns, so it stays limited to them.
        self.assertIn("column fare_amount is outside the scanner", tool_supports(by_id["duckdb"], fare))

    def test_zparq_fields_mode_is_a_record_reader(self):
        by_id = {tool.id: tool for tool in make_tools(argparse.Namespace(python=DEFAULT_PYTHON))}
        tool = by_id["zparq-fields"]
        self.assertEqual(tool.output, "record_batch")
        self.assertEqual(tool.command_prefix[-2:], ["--reader", "fields"])
        record_case = sample_case(column="int64,string", reduction="record_fields", physical_type="INT64,BYTE_ARRAY", required_encodings=("PLAIN",))
        self.assertEqual(tool_supports(tool, record_case), [])

    def test_read_history_skips_bad_lines(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "history.jsonl").write_text('{"run_id": "a"}\nnot json\n[1, 2]\n{"run_id": "b"}\n', encoding="utf-8")
            self.assertEqual([entry["run_id"] for entry in read_history(root)], ["a", "b"])
            self.assertEqual(read_history(root / "missing"), [])

    def test_baselines_are_reported_apart_and_not_ranked(self):
        case = sample_case()
        results = [
            {"case": case.id, "tool": "scan", "status": "ok", "state": "fresh", "output": "dense_batch",
             "metrics": {"wall_time": {"mean": 100_000_000.0}}, "sample_count": 5},
            {"case": case.id, "tool": "startup-native", "status": "ok", "state": "fresh", "output": "startup",
             "metrics": {"wall_time": {"mean": 10_000_000.0}}, "sample_count": 5},
        ]
        text = "\n".join(render_case_section(case, {}, results, {}))
        self.assertIn("Fastest per output group: dense_batch 100.0 ms.", text)
        self.assertNotIn("startup 10.0 ms", text)
        self.assertIn("| Baseline | ms | median | min | cv % | n | state |", text)
        self.assertIn("| startup-native | 10.0 |", text)

    def test_zparq_rows_subtract_the_launcher_baseline(self):
        def reader(command_prefix):
            return Tool(id="r", label="r", family="x", output="dense_batch", capabilities=capabilities(),
                        command_prefix=command_prefix, binary=None, source_paths=[])

        self.assertEqual(per_scan_baseline_id(reader([*ZPARQ_LAUNCHER, "/bin/parquet_scan"])), "startup-zparq")
        self.assertEqual(per_scan_baseline_id(reader(["/bin/parquet_scan"])), "startup-native")
        self.assertEqual(per_scan_baseline_id(None), "startup-native")

    def test_report_shows_median_min_and_cv(self):
        case = sample_case()
        results = [
            {"case": case.id, "tool": "scan", "status": "ok", "state": "fresh", "output": "dense_batch",
             "metrics": {"wall_time": {"mean": 100e6, "median": 98e6, "min": 90e6, "std_dev": 5e6}}, "sample_count": 5},
        ]
        text = "\n".join(render_case_section(case, {}, results, {}))
        self.assertIn("| 100.0 | 98.0 | 90.0 | 5.0 |", text)
        self.assertIn("| Tool | Output | ms | median | min | cv % |", text)

    def test_report_shows_batch_load_and_change_from_earlier_run(self):
        case = sample_case()
        results = [
            {"case": case.id, "tool": "scan", "status": "ok", "state": "fresh", "output": "dense_batch",
             "identity_crc": "a", "metrics": {"wall_time": {"mean": 110e6}}, "sample_count": 5,
             "load1_before": 1.5, "load1_after": 2.25},
        ]
        previous = {(case.id, "scan"): {"identity_crc": "a", "metrics": {"wall_time": {"mean": 100e6}}}}
        text = "\n".join(render_case_section(case, {}, results, previous))
        self.assertIn("Timed batch load1: 1.50 before, 2.25 after.", text)
        self.assertIn("| +10.0% |", text)

    def test_per_scan_column_removes_the_native_startup_of_the_same_batch(self):
        case = sample_case()
        results = [
            {"case": case.id, "tool": "scan", "status": "ok", "state": "fresh", "output": "dense_batch",
             "metrics": {"wall_time": {"mean": 100e6}}, "sample_count": 5},
            {"case": case.id, "tool": "startup-native", "status": "ok", "state": "fresh", "output": "startup",
             "metrics": {"wall_time": {"mean": 10e6}}, "sample_count": 5},
        ]
        text = "\n".join(render_case_section(case, {}, results, {}, repeats=3))
        # (100 ms - 10 ms) / 3 scans per process, and the startup share is 10 of 100.
        self.assertIn("| 30.00 | 10 |", text)
        self.assertIn("| Tool | Output | ms | median | min | cv % | per scan ms | startup % |", text)

    def test_per_scan_column_needs_fresh_rows_of_one_batch(self):
        case = sample_case()
        results = [
            {"case": case.id, "tool": "scan", "status": "ok", "state": "cached", "output": "dense_batch",
             "metrics": {"wall_time": {"mean": 100e6}}, "sample_count": 5},
            {"case": case.id, "tool": "startup-native", "status": "ok", "state": "fresh", "output": "startup",
             "metrics": {"wall_time": {"mean": 10e6}}, "sample_count": 5},
        ]
        text = "\n".join(render_case_section(case, {}, results, {}, repeats=3))
        row = next(line for line in text.splitlines() if line.startswith("| scan |"))
        cells = [cell.strip() for cell in row.strip("|").split("|")]
        self.assertEqual(cells[6:8], ["-", "-"])

    def test_python_rows_share_their_own_startup_baseline(self):
        case = sample_case()
        py_tool = sample_tool(id="pyarrow", label="PyArrow", output="arrow_table", peer="python")
        results = [
            {"case": case.id, "tool": "pyarrow", "status": "ok", "state": "fresh", "output": "arrow_table",
             "metrics": {"wall_time": {"mean": 400e6}}, "sample_count": 5},
            {"case": case.id, "tool": "startup-native", "status": "ok", "state": "fresh", "output": "startup",
             "metrics": {"wall_time": {"mean": 10e6}}, "sample_count": 5},
            {"case": case.id, "tool": "startup-pyarrow", "status": "ok", "state": "fresh", "output": "startup",
             "metrics": {"wall_time": {"mean": 100e6}}, "sample_count": 5},
        ]
        text = "\n".join(render_case_section(case, {"pyarrow": py_tool}, results, {}, repeats=1))
        # The per-scan figure removes the native exec; the startup share is the interpreter's 100 of 400.
        self.assertIn("| 390.00 | 25 |", text)

    def test_manifests_for_real_data_and_dictionary_pages_select_known_cases(self):
        from harness.constants import REDUCTION_RECORDS
        known = ALL_REDUCTIONS | {REDUCTION_RECORDS}
        for name, tiers in (("real-data.json", {"zstd", "wide", "bytes"}), ("dictionary.json", {"dictionary"})):
            cases = _manifest_cases(BENCH / "manifests" / name, BENCH / ".." / "data" / "bench")
            ids = [entry["id"] for entry in cases]
            self.assertTrue(ids, name)
            self.assertEqual(len(ids), len(set(ids)), name)
            for entry in cases:
                if "reduction" in entry:
                    self.assertIn(entry["reduction"], known, name)
                self.assertIn(entry.get("tier", "default"), tiers, name)
        real = _manifest_cases(BENCH / "manifests" / "real-data.json", BENCH / ".." / "data" / "bench")
        wide = [entry for entry in real if entry.get("tier") == "wide"]
        self.assertTrue(wide)
        self.assertTrue(all(len(entry["column"].split(",")) == 105 for entry in wide))
        self.assertTrue({entry["file"].name for entry in wide} <= {"hits_1.parquet", "hits_1x6.parquet"})

    def test_dictionary_pages_file_has_dictionary_encoded_pages(self):
        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            code = (
                "import sys\n"
                "sys.path.insert(0, sys.argv[1])\n"
                "import generate\n"
                "generate.write_dictionary_pages(sys.argv[2], 4096)\n"
            )
            subprocess.run(
                [str(DEFAULT_PYTHON), "-c", code, str(BENCH), directory],
                check=True,
                capture_output=True,
                text=True,
            )
            file = Path(directory) / "dictionary" / "v1" / "dict_pages_4096.parquet"
            script = (
                "import json, sys\n"
                "import pyarrow.parquet as pq\n"
                "md = pq.ParquetFile(sys.argv[1]).metadata\n"
                "print(json.dumps({'rows': md.num_rows, 'encodings': sorted({str(e) for i in range(md.num_columns) for e in md.row_group(0).column(i).encodings})}))\n"
            )
            info = json.loads(subprocess.run([str(DEFAULT_PYTHON), "-c", script, str(file)], check=True, capture_output=True, text=True).stdout)
            self.assertEqual(info["rows"], 4096)
            self.assertTrue(any("DICTIONARY" in encoding for encoding in info["encodings"]), info)

    def test_build_only_builds_and_runs_nothing(self):
        from harness.run import cmd_run

        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tool = stub_scan_tool(root, "stub-scan", "rows=0 nulls=0 acc=0")
            args = run_namespace(root, root / "data", make_zebrac_stub(root), build_only=True)
            with patch("harness.run.make_tools", return_value=[tool]), contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(cmd_run(args), 0)
            self.assertIn("stub-scan: built", out.getvalue())
            self.assertFalse((root / "reports").exists())

    def test_interrupted_run_is_recorded_as_interrupted(self):
        from harness.run import cmd_run

        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            data.mkdir()
            write_parquet(DEFAULT_PYTHON, data / "benches_tiny.parquet", {"int64": ["int64", [1, 2, None, 4]]})
            tool = stub_scan_tool(root, "stub-ok", "rows=4 nulls=1 acc=7")
            args = run_namespace(root, data, make_zebrac_stub(root))
            with patch("harness.run.make_tools", return_value=[tool]), patch("harness.run.time_batches", side_effect=KeyboardInterrupt), contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(KeyboardInterrupt):
                    cmd_run(args)
            reports = list((root / "reports").glob("*/report.json"))
            self.assertEqual(len(reports), 1)
            self.assertEqual(json.loads(reports[0].read_text())["run"]["status"], "interrupted")

    def test_timing_lock_fails_naming_a_lock_that_stays_busy(self):
        from harness.process import timing_lock

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "timing.lock"
            with path.open("a+") as holder:
                fcntl.flock(holder.fileno(), fcntl.LOCK_EX)
                with self.assertRaisesRegex(HarnessError, "timing lock .*timing.lock stayed busy"):
                    with timing_lock(path, wait_s=0.2):
                        self.fail("the block ran without the lock")
            with timing_lock(path, wait_s=0.2):
                pass

    def test_timed_batches_hold_the_timing_lock(self):
        from harness import run as run_module
        from harness.run import cmd_run

        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            data.mkdir()
            write_parquet(DEFAULT_PYTHON, data / "benches_tiny.parquet", {"int64": ["int64", [1, 2, None, 4]]})
            tool = stub_scan_tool(root, "stub-ok", "rows=4 nulls=1 acc=7")
            args = run_namespace(root, data, make_zebrac_stub(root))
            held = []
            real_zebrac = run_module.run_zebrac

            def zebrac_under_lock(*call, **options):
                with args.timing_lock.open("a+") as probe:
                    try:
                        fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        held.append(True)
                    else:
                        held.append(False)
                return real_zebrac(*call, **options)

            with patch("harness.run.make_tools", return_value=[tool]), patch("harness.run.run_zebrac", side_effect=zebrac_under_lock), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(cmd_run(args), 0)
            self.assertEqual(held, [True])

    def test_run_orchestration_with_stub_tools(self):
        from harness.run import cmd_run

        if not DEFAULT_PYTHON.exists():
            self.skipTest(f"benchmark Python environment is missing: {DEFAULT_PYTHON}")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            data.mkdir()
            write_parquet(DEFAULT_PYTHON, data / "benches_tiny.parquet", {"int64": ["int64", [1, 2, None, 4]]})
            tools = [
                stub_scan_tool(root, "stub-ok", "rows=4 nulls=1 acc=7"),
                stub_scan_tool(root, "stub-wrong", "rows=4 nulls=0 acc=7"),
                stub_scan_tool(root, "stub-startup", "startup only", baseline=True),
            ]
            args = run_namespace(root, data, make_zebrac_stub(root))
            reports = root / "reports"

            def run_once(env=None):
                # A run's environment is part of its identity, so a changed env starts from no cache.
                with patch("harness.run.make_tools", return_value=tools), contextlib.redirect_stdout(io.StringIO()):
                    with patch("harness.run.bench_env", return_value=env or bench_env()):
                        return cmd_run(args)

            # First run: the wrong tool fails its check, the baseline is timed but not checked.
            self.assertEqual(run_once(), 1)
            first = latest_report(reports)
            rows = {row["tool"]: row for row in first["results"]}
            self.assertEqual(first["run"]["status"], "partial")
            self.assertEqual(rows["stub-ok"]["state"], "fresh")
            self.assertIn("reference mismatch", rows["stub-wrong"]["error"])
            self.assertEqual(rows["stub-startup"]["check_state"], "none")
            self.assertEqual(rows["stub-startup"]["output"], "startup")
            self.assertTrue((reports / first["run"]["id"] / "raw" / "benches_tiny-int64.json").exists())
            self.assertIn("load1_before", rows["stub-ok"])

            # Second run: timed rows come from the cache; the wrong tool is checked again.
            self.assertEqual(run_once(), 1)
            second = latest_report(reports)
            rows = {row["tool"]: row for row in second["results"]}
            self.assertEqual(rows["stub-ok"]["state"], "cached")
            self.assertEqual(rows["stub-startup"]["state"], "cached")
            self.assertIn("reference mismatch", rows["stub-wrong"]["error"])
            self.assertEqual(len(read_history(reports)), 2)

            # Third run: a stub that reports one sample per command fails its timing.
            env = dict(bench_env(), STUB_MODE="few-samples")
            self.assertEqual(run_once(env=env), 1)
            third = latest_report(reports)
            rows = {row["tool"]: row for row in third["results"]}
            self.assertIn("unreliable timing", rows["stub-ok"]["error"])
            self.assertIn("unreliable timing", rows["stub-startup"]["error"])



def write_script(path, text):
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)
    return path


def make_zebrac_stub(root):
    return write_script(root / "zebrac", "#!" + sys.executable + "\n" + ZEBRAC_STUB_BODY)


def stub_scan_tool(root, tool_id, output_line, *, baseline=False):
    """A tool whose program prints a fixed line. Its build is `true`, so it builds at once."""
    binary = write_script(root / f"{tool_id}-bin", f"#!/bin/sh\necho '{output_line}'\n")
    caps = capabilities(
        codecs=STANDARD_CODECS,
        encodings=STANDARD_ENCODINGS,
        physical_types={"INT64"},
        columns={"int64"},
        reductions=ALL_REDUCTIONS,
    )
    if baseline:
        return Tool(id=tool_id, label=tool_id, family="baseline", output="startup", capabilities=caps,
                    command_prefix=[str(binary)], binary=binary, source_paths=[], baseline=True)
    return Tool(id=tool_id, label=tool_id, family="stub", output="dense_batch", capabilities=caps,
                command_prefix=[str(binary)], binary=binary, source_paths=[],
                build_cmd=["/bin/true"], build_cwd=root)


def run_namespace(root, data, zebrac, **changes):
    """The options of `run` for a test: the parser's defaults, then a scratch tree,
    a zebrac stub, and short timing settings, then CHANGES."""
    values = vars(build_parser().parse_args(["run"]))
    values.update(
        data_dir=data,
        case=["benches_tiny-int64"],
        cache_dir=root / "cache",
        report_dir=root / "reports",
        zebrac=str(zebrac),
        quiet=True,
        min_samples=3,
        max_samples=3,
        duration=100,
        timeout=60,
        check_timeout=60,
        build_timeout=120,
        timing_lock=root / "timing.lock",
    )
    values.update(changes)
    return argparse.Namespace(**values)


def latest_report(report_root):
    """The report.json of the newest run under report_root."""
    runs = sorted(path for path in report_root.iterdir() if (path / "report.json").exists())
    return json.loads((runs[-1] / "report.json").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
