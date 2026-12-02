"""Negative controls for oracles.py: a comparator that cannot see a changed
value, a moved null, changed levels, or a crash would pass everything."""

import argparse
import copy
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from dump_text import agree
from oracles import AGREEMENT, FileResult, Run, cmd_conformance, compare_column, explained, pyarrow_verdicts, zparq_output

import sys

FLAT_Z = {"path": ["b"], "physical": 0, "rows": 4, "values": ["1", None, "0", "1"], "definition_levels": None, "repetition_levels": None}
FLAT_R = {"path": ["b"], "physical": 0, "max_definition_level": 1, "max_repetition_level": 0, "rows": 4, "values": ["1", "0", "1"], "definition_levels": [1, 0, 1, 1], "repetition_levels": []}
NESTED_Z = {"path": ["l", "list", "element"], "physical": 1, "rows": 2, "values": ["01000000", None, "02000000"], "definition_levels": [3, 2, 3], "repetition_levels": [0, 1, 0]}
NESTED_R = {"path": ["l", "list", "element"], "physical": 1, "max_definition_level": 3, "max_repetition_level": 1, "rows": 2, "values": ["01000000", "02000000"], "definition_levels": [3, 2, 3], "repetition_levels": [0, 1, 0]}


class Fake:
    def __init__(self, status="ok", columns=None, error=""):
        self.status, self.columns, self.error = status, columns or {}, error


class CompareColumn(unittest.TestCase):
    def test_equal_columns_agree(self):
        self.assertIsNone(compare_column(FLAT_Z, FLAT_R))
        self.assertIsNone(compare_column(NESTED_Z, NESTED_R))

    def test_changed_value_differs(self):
        z = copy.deepcopy(FLAT_Z)
        z["values"][3] = "0"
        self.assertIn("value", compare_column(z, FLAT_R))

    def test_moved_null_differs(self):
        z = copy.deepcopy(FLAT_Z)
        z["values"] = ["1", "0", None, "1"]
        self.assertEqual(compare_column(z, FLAT_R), "null positions differ")

    def test_changed_levels_differ(self):
        z = copy.deepcopy(NESTED_Z)
        z["repetition_levels"] = [0, 0, 1]
        self.assertEqual(compare_column(z, NESTED_R), "repetition levels differ")

    def test_physical_type_and_rows_are_compared(self):
        z = copy.deepcopy(FLAT_Z)
        z["physical"] = 1
        self.assertIn("physical", compare_column(z, FLAT_R))
        z = copy.deepcopy(FLAT_Z)
        z["rows"] = 5
        self.assertIn("rows", compare_column(z, FLAT_R))


def line(values, definition, repetition=None, **head):
    """One line of a dump, in the order of fields both dumps write."""
    leaf = {"group": 0, "column": 0, "path": ['a "b"', "c"], "max_definition_level": 1, "max_repetition_level": 0, "physical": 1,
            "rows": len(values), **head, "values": values, "definition_levels": definition, "repetition_levels": repetition}
    return json.dumps(leaf, separators=(",", ":")).encode() + b"\n"


class TextAgreement(unittest.TestCase):
    """Two lines that `agree` accepts must also be equal once parsed."""

    PEER = dict(values=["0a", "", "0b"], definition=[0, 1, 0, 1, 1, 0], repetition=[], rows=6)

    def test_flat_leaf_with_nulls(self):
        peer = line(**self.PEER)
        self.assertTrue(agree(line([None, "0a", None, "", "0b", None], None), peer))
        for values in ([None, "0a", None, "", "0c", None], ["0a", None, None, "", "0b", None], [None, "0a", None, "0b", "", None],
                       [None, "0a", None, "", "0b"], [None, "0a", None, "", "0b", None, None], ["0a", "", "0b"], []):
            self.assertFalse(agree(line(values, None, rows=6), peer), values)

    def test_leaf_without_values(self):
        self.assertTrue(agree(line([None, None], None), line([], [0, 0], [], rows=2)))
        self.assertTrue(agree(line([], None), line([], [], [])))
        self.assertFalse(agree(line([], None, rows=2), line([], [0, 0], [], rows=2)))

    def test_required_leaf_has_no_nulls(self):
        peer = line(["0a", "0b"], [], [], max_definition_level=0)
        self.assertTrue(agree(line(["0a", "0b"], None), peer))
        self.assertFalse(agree(line(["0a", None, "0b"], None, rows=2), peer))

    def test_levels_are_compared_as_written(self):
        peer = line(["0a"], [3, 1], [0, 1], max_definition_level=3, max_repetition_level=1, rows=1)
        self.assertTrue(agree(line(["0a"], [3, 1], [0, 1], rows=1), peer))
        for changed in (line(["0a"], [3, 2], [0, 1], rows=1), line(["0a"], [3, 1], [0, 0], rows=1), line(["0a"], [3, 1], rows=1), line(["0a"], None, rows=1)):
            self.assertFalse(agree(changed, peer))

    def test_head_is_compared(self):
        peer = line(["0a"], [1], [])
        self.assertTrue(agree(line(["0a"], None), peer))
        for head in ({"rows": 2}, {"physical": 2}, {"path": ["a"]}):
            self.assertFalse(agree(line(["0a"], None, **head), peer))

    def test_a_line_that_is_cut_does_not_agree(self):
        peer = line(["0a"], [1], [])
        for end in range(len(peer) - 1):
            self.assertFalse(agree(line(["0a"], None), peer[:end]))


class Classify(unittest.TestCase):
    def result(self, z, r):
        return FileResult("f", z, r)

    def test_crash_is_worst(self):
        self.assertEqual(self.result(Fake("crash", error="exit -6"), Fake()).outcome, "crash")
        self.assertEqual(self.result(Fake("timeout"), Fake()).outcome, "crash")

    def test_value_difference(self):
        z = copy.deepcopy(FLAT_Z)
        z["values"][0] = "0"
        self.assertEqual(self.result(Fake(columns={(0, 0): z}), Fake(columns={(0, 0): FLAT_R})).outcome, "differ")

    def test_unsupported_and_rejects(self):
        z = Fake(columns={(0, 0): {"path": ["b"], "error": "UnsupportedEncoding"}})
        self.assertEqual(self.result(z, Fake(columns={(0, 0): FLAT_R})).outcome, "unsupported:UnsupportedEncoding")
        self.assertEqual(self.result(Fake("reject", error="InvalidMagic"), Fake("reject")).outcome, "both-reject")
        self.assertEqual(self.result(Fake(columns={(0, 0): FLAT_Z}), Fake("reject", error="x")).outcome, "peer-reject")

    def test_missing_column_differs(self):
        self.assertEqual(self.result(Fake(columns={(0, 0): FLAT_Z}), Fake(columns={})).outcome, "differ")


class PeerCrash(unittest.TestCase):
    def result(self, z, r):
        return FileResult("f", z, r)

    def test_peer_crash_is_its_own_outcome(self):
        crashed = Fake("crash", error="exit -6")
        self.assertEqual(self.result(Fake(columns={(0, 0): FLAT_Z}), crashed).outcome, "peer-crash")
        self.assertEqual(self.result(Fake("reject", error="InvalidMagic"), Fake("timeout")).outcome, "peer-crash")
        z = Fake(columns={(0, 0): {"path": ["b"], "error": "UnsupportedEncoding"}})
        self.assertEqual(self.result(z, crashed).outcome, "peer-crash,unsupported:UnsupportedEncoding")

    def test_peer_crash_is_never_agreement_and_is_excused_only_like_a_peer_reject(self):
        same = {(0, 0): FLAT_Z}
        result = self.result(Fake(columns=same), Fake("crash", error="exit -6"))
        self.assertNotIn(result.outcome, AGREEMENT)
        self.assertTrue(explained(result, [], Fake(columns=same)))
        self.assertFalse(explained(result, [], Fake(columns={(0, 0): FLAT_R})))
        self.assertFalse(explained(result, [("peer-crash", "-", "a rule may name it")], None))
        self.assertTrue(explained(result, [("peer-crash", "-", "a rule may name it")], None, peer=lambda found: {(0, 0): "agree"}))


class PyArrowTieBreak(unittest.TestCase):
    """PyArrow's verdict decides a difference, and a rule only excuses a peer part
    when every column zparq read equals the undamaged file or agrees with PyArrow."""

    def result(self, z, r):
        return FileResult("f", z, r)

    def test_differ_is_explained_only_when_pyarrow_agrees_on_every_column(self):
        changed = {**FLAT_Z, "values": ["0", None, "0", "1"]}
        result = self.result(Fake(columns={(0, 0): changed}), Fake(columns={(0, 0): FLAT_R}))
        self.assertEqual(result.outcome, "differ")
        self.assertTrue(explained(result, [], None, peer=lambda found: {(0, 0): "agree"}))
        self.assertFalse(explained(result, [], None, peer=lambda found: {(0, 0): "differ"}))
        self.assertFalse(explained(result, [], None, peer=lambda found: {(0, 0): "refused"}))
        self.assertFalse(explained(result, [], None, peer=lambda found: None))
        self.assertFalse(explained(result, [], None))

    def test_crash_is_never_excused_even_when_pyarrow_agrees(self):
        result = self.result(Fake("crash", error="exit -6"), Fake())
        self.assertFalse(explained(result, [], None, peer=lambda found: {}))

    def test_peer_reject_with_renamed_column_needs_pyarrow_agreement(self):
        renamed = {**FLAT_Z, "path": ["c"]}
        result = self.result(Fake(columns={(0, 0): renamed}), Fake("reject", error="Unexpected CompressionCodec 17"))
        self.assertEqual(result.outcome, "peer-reject")
        rule = [("peer-reject", "Unexpected CompressionCodec", "a rule for the cause")]
        self.assertFalse(explained(result, rule, Fake(columns={(0, 0): FLAT_Z})))
        self.assertTrue(explained(result, [], None, peer=lambda found: {(0, 0): "agree"}))
        self.assertFalse(explained(result, [], None, peer=lambda found: {(0, 0): "refused"}))

    def test_rule_excuses_a_refused_column_only_when_it_equals_the_undamaged_file(self):
        other = {**FLAT_Z, "path": ["c"]}
        original = Fake(columns={(0, 0): FLAT_Z, (0, 1): other})
        damaged = Fake(columns={(0, 0): FLAT_Z, (0, 1): {**other, "values": ["0", None, "0", "1"]}})
        result = self.result(damaged, Fake("reject", error="Unexpected PageType"))
        rule = [("peer-reject", "Unexpected PageType", "a rule for the cause")]
        self.assertFalse(explained(result, rule, original, peer=lambda found: {(0, 0): "refused", (0, 1): "refused"}))
        self.assertFalse(explained(result, rule, original, peer=lambda found: {(0, 0): "refused", (0, 1): "differ"}))
        self.assertTrue(explained(result, rule, original, peer=lambda found: {(0, 0): "refused", (0, 1): "agree"}))

    def test_reader_disagreement_inside_a_differ_is_never_excused_by_a_rule(self):
        changed = {**FLAT_Z, "values": ["0", None, "0", "1"]}
        result = self.result(Fake(columns={(0, 0): changed}), Fake(columns={(0, 0): FLAT_R}))
        rule = [("differ", "-", "not a rule row")]
        self.assertFalse(explained(result, rule, None, peer=lambda found: {(0, 0): "differ"}))


class PyArrowVerdicts(unittest.TestCase):
    def test_a_damaged_field_refuses_only_its_own_columns(self):
        import compare_pyarrow
        import pyarrow as pa
        import pyarrow.parquet as pq

        table = pa.table({"a": pa.array(range(1000), pa.int64()),
                          "s": pa.array([{"x": i, "y": f"v{i}"} for i in range(1000)]),
                          "b": pa.array([f"value {i}" for i in range(1000)])})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "damaged.parquet"
            pq.write_table(table, path, compression="snappy", use_dictionary=False)
            reference = pq.ParquetFile(path)
            leaves = compare_pyarrow.expected_leaves(reference.read_row_group(0), reference.schema)

            def record(index):
                leaf = leaves[index]
                return {"path": leaf["column"].path.split("."), "physical": compare_pyarrow.PHYSICAL_TYPES.index(leaf["column"].physical_type),
                        "rows": 1000, "values": leaf["values"], "entries": len(leaf["definitions"]),
                        "nulls": sum(value != leaf["max_def"] for value in leaf["definitions"]),
                        "definition_levels": leaf["definitions"] if leaf["max_def"] > 1 or leaf["max_rep"] else None,
                        "repetition_levels": leaf["repetitions"] if leaf["max_rep"] else None}

            request = {"path": str(path), "columns": [[0, index, record(index)] for index in range(4)]}
            self.assertEqual(sorted(pyarrow_verdicts(compare_pyarrow, request)), [(0, index, "agree") for index in range(4)])
            # Overwrites the middle of the last column's compressed page.
            chunk = reference.metadata.row_group(0).column(3)
            data = bytearray(path.read_bytes())
            middle = chunk.data_page_offset + chunk.total_compressed_size // 2
            data[middle:middle + 64] = bytes(64)
            path.write_bytes(data)
            with self.assertRaises(OSError):
                pq.ParquetFile(path).read_row_group(0)
            self.assertEqual(sorted(pyarrow_verdicts(compare_pyarrow, request)),
                             [(0, 0, "agree"), (0, 1, "agree"), (0, 2, "agree"), (0, 3, "refused")])


    def test_a_struct_refuses_only_its_damaged_leaf(self):
        import compare_pyarrow
        import pyarrow as pa
        import pyarrow.parquet as pq

        table = pa.table({"s": pa.array([{"x": i, "y": f"v{i}"} for i in range(1000)])})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "struct.parquet"
            pq.write_table(table, path, compression="snappy", use_dictionary=False)
            reference = pq.ParquetFile(path)
            leaves = compare_pyarrow.expected_leaves(reference.read_row_group(0), reference.schema)

            def record(index):
                leaf = leaves[index]
                return {"path": leaf["column"].path.split("."), "physical": compare_pyarrow.PHYSICAL_TYPES.index(leaf["column"].physical_type),
                        "rows": 1000, "values": leaf["values"], "entries": len(leaf["definitions"]),
                        "nulls": sum(value != leaf["max_def"] for value in leaf["definitions"]),
                        "definition_levels": leaf["definitions"] if leaf["max_def"] > 1 else None, "repetition_levels": None}

            request = {"path": str(path), "columns": [[0, index, record(index)] for index in range(2)]}
            self.assertEqual(sorted(pyarrow_verdicts(compare_pyarrow, request)), [(0, 0, "agree"), (0, 1, "agree")])
            # Overwrites the middle of the x leaf's compressed page: the struct no longer reads whole.
            chunk = reference.metadata.row_group(0).column(0)
            data = bytearray(path.read_bytes())
            middle = chunk.data_page_offset + chunk.total_compressed_size // 2
            data[middle:middle + 64] = bytes(64)
            path.write_bytes(data)
            with self.assertRaises(OSError):
                pq.ParquetFile(path).read_row_group(0, columns=["s.x"])
            self.assertEqual(sorted(pyarrow_verdicts(compare_pyarrow, request)), [(0, 0, "refused"), (0, 1, "agree")])


def leaf(path, values):
    """A required flat leaf of two rows, as zparq and parquet-rs dump it."""
    return {"path": path, "physical": 1, "rows": 2, "values": values, "definition_levels": None, "repetition_levels": None,
            "max_definition_level": 0, "max_repetition_level": 0}


class RecordLayoutRule(unittest.TestCase):
    """A column that PyArrow reads differently is zparq's reading when parquet-rs reads
    it exactly as zparq does and the record layout refuses its top-level field."""

    RULES = [("unsupported:*", "-", "a named refusal of a column")]
    LEAF_X = leaf(["s", "x"], ["01000000", "02000000"])
    DAMAGED = leaf(["s", "y"], ["03000000", "04000000"])
    ORIGINAL = leaf(["s", "y"], ["00000000", "04000000"])
    REFUSED_Z = leaf(["s", "z"], ["05000000", "06000000"])
    OTHER = leaf(["t"], ["07000000", "08000000"])

    def case(self, peer_damaged=DAMAGED, peer_refused=False):
        """zparq refuses s.z, as in case 153768; parquet-rs reads s.z and the damaged leaf s.y."""
        zparq = Fake(columns={(0, 0): self.LEAF_X, (0, 1): self.DAMAGED,
                              (0, 2): {"path": ["s", "z"], "error": "InvalidMetadata"}, (0, 3): self.OTHER})
        peer_columns = {(0, 0): self.LEAF_X, (0, 1): {"path": ["s", "y"], "error": "Truncated"} if peer_refused else peer_damaged,
                        (0, 2): self.REFUSED_Z, (0, 3): self.OTHER}
        return FileResult("case.parquet", zparq, Fake(columns=peer_columns))

    def original(self):
        return Fake(columns={(0, 0): self.LEAF_X, (0, 1): self.ORIGINAL, (0, 3): self.OTHER})

    def pyarrow(self, found):
        return {(0, 0): "agree", (0, 1): "differ", (0, 3): "agree"}

    def test_refused_field_excuses_the_damaged_leaf_that_both_decoders_read_alike(self):
        case = self.case()
        self.assertEqual(case.outcome, "unsupported:InvalidMetadata")
        record = Fake(columns={(0, 0): self.LEAF_X, (0, 1): self.DAMAGED,
                               (0, 2): {"path": ["s", "z"], "error": "InvalidMetadata"}, (0, 3): self.OTHER})
        self.assertTrue(explained(case, self.RULES, self.original(), peer=self.pyarrow, record=lambda: record))

    def test_a_record_layout_that_refuses_the_damaged_leaf_too_excuses_it(self):
        refused = {"path": ["s", "y"], "error": "InvalidMetadata"}
        record = Fake(columns={(0, 0): refused, (0, 1): refused, (0, 2): refused, (0, 3): self.OTHER})
        self.assertTrue(explained(self.case(), self.RULES, self.original(), peer=self.pyarrow, record=lambda: record))

    def test_a_record_layout_that_reads_the_field_does_not_excuse_it(self):
        record = Fake(columns={(0, 0): self.LEAF_X, (0, 1): self.DAMAGED, (0, 2): self.REFUSED_Z, (0, 3): self.OTHER})
        self.assertFalse(explained(self.case(), self.RULES, self.original(), peer=self.pyarrow, record=lambda: record))

    def test_a_refusal_of_another_field_does_not_excuse_it(self):
        record = Fake(columns={(0, 0): self.LEAF_X, (0, 1): self.DAMAGED, (0, 2): self.REFUSED_Z,
                               (0, 3): {"path": ["t"], "error": "InvalidMetadata"}})
        self.assertFalse(explained(self.case(), self.RULES, self.original(), peer=self.pyarrow, record=lambda: record))

    def test_a_record_layout_refused_as_a_whole_does_not_excuse_it(self):
        record = Fake("reject", error="InvalidMetadata")
        self.assertFalse(explained(self.case(), self.RULES, self.original(), peer=self.pyarrow, record=lambda: record))

    def test_refused_field_excuses_a_damaged_leaf_that_pyarrow_refuses(self):
        refuses = lambda found: {(0, 0): "agree", (0, 1): "refused", (0, 3): "agree"}
        record = Fake(columns={(0, 0): self.LEAF_X, (0, 1): self.DAMAGED,
                               (0, 2): {"path": ["s", "z"], "error": "InvalidMetadata"}, (0, 3): self.OTHER})
        self.assertTrue(explained(self.case(), self.RULES, self.original(), peer=refuses, record=lambda: record))

    def test_a_record_layout_that_reads_the_field_does_not_excuse_a_leaf_pyarrow_refuses(self):
        refuses = lambda found: {(0, 0): "agree", (0, 1): "refused", (0, 3): "agree"}
        record = Fake(columns={(0, 0): self.LEAF_X, (0, 1): self.DAMAGED, (0, 2): self.REFUSED_Z, (0, 3): self.OTHER})
        self.assertFalse(explained(self.case(), self.RULES, self.original(), peer=refuses, record=lambda: record))

    def test_a_map_refused_on_assembly_excuses_its_value_leaf_that_pyarrow_refuses(self):
        """A damaged map value leaf has no entries where its key leaf has them. PyArrow refuses
        the leaf; the record layout refuses the map when it assembles it, so no record holds it."""
        key = leaf(["m", "key"], ["6b31", "6b33"])
        damaged = leaf(["m", "value"], ["01000000", "02000000"])
        original = leaf(["m", "value"], ["01000000", "00000000"])
        other = leaf(["n"], ["03000000", "04000000"])
        zparq = Fake(columns={(0, 0): self.LEAF_X, (0, 1): key, (0, 2): damaged,
                              (0, 3): {"path": ["n"], "error": "CorruptPage"}})
        peer = Fake(columns={(0, 0): self.LEAF_X, (0, 1): key, (0, 2): damaged, (0, 3): other})
        case = FileResult("case.parquet", zparq, peer)
        self.assertEqual(case.outcome, "unsupported:CorruptPage")
        reference = Fake(columns={(0, 0): self.LEAF_X, (0, 1): key, (0, 2): original, (0, 3): other})
        pyarrow = lambda found: {(0, 0): "agree", (0, 1): "agree", (0, 2): "refused"}
        assembled = Fake(columns={(0, 1): {"path": ["m", "key"], "error": "InvalidMetadata"},
                                  (0, 2): {"path": ["m", "value"], "error": "InvalidMetadata"},
                                  (0, 3): {"path": ["n"], "error": "CorruptPage"}})
        self.assertTrue(explained(case, self.RULES, reference, peer=pyarrow, record=lambda: assembled))
        read = Fake(columns={(0, 3): {"path": ["n"], "error": "CorruptPage"}})
        self.assertFalse(explained(case, self.RULES, reference, peer=pyarrow, record=lambda: read))

    def test_parquet_rs_must_read_the_damaged_leaf(self):
        record = Fake(columns={(0, 1): {"path": ["s", "y"], "error": "InvalidMetadata"}, (0, 2): {"path": ["s", "z"], "error": "InvalidMetadata"}})
        case = self.case(peer_refused=True)
        self.assertFalse(explained(case, self.RULES, self.original(), peer=self.pyarrow, record=lambda: record))

    def test_a_value_parquet_rs_reads_differently_is_not_excused(self):
        record = Fake(columns={(0, 0): self.LEAF_X, (0, 1): {"path": ["s", "y"], "error": "InvalidMetadata"}, (0, 2): {"path": ["s", "z"], "error": "InvalidMetadata"}})
        case = self.case(peer_damaged=leaf(["s", "y"], ["03000000", "0a000000"]))
        self.assertEqual(case.outcome, "differ")
        self.assertFalse(explained(case, self.RULES, self.original(), peer=self.pyarrow, record=lambda: record))

    def test_without_a_rule_row_the_refusal_is_not_excused(self):
        record = Fake(columns={(0, 0): self.LEAF_X, (0, 1): {"path": ["s", "y"], "error": "InvalidMetadata"}, (0, 2): {"path": ["s", "z"], "error": "InvalidMetadata"}})
        self.assertFalse(explained(self.case(), [], self.original(), peer=self.pyarrow, record=lambda: record))

    def test_the_record_layout_is_read_only_when_a_rule_needs_it(self):
        calls = []

        def record():
            calls.append(True)
            return Fake(columns={})

        self.assertTrue(explained(self.case(), self.RULES, self.original(), peer=lambda found: {(0, 0): "agree", (0, 1): "agree", (0, 3): "agree"}, record=record))
        self.assertEqual(calls, [])


class RunLimits(unittest.TestCase):
    def test_run_refuses_a_child_that_allocates_past_its_address_space_limit(self):
        self.assertEqual(Run([sys.executable, "-c", "bytearray(2 << 30)"], timeout=60).status, "reject")


class Differ(unittest.TestCase):
    def test_recorded_difference_covers_every_zparq_value(self):
        other = {**FLAT_Z, "path": ["c"]}

        def result(first, second):
            return FileResult("f", Fake(columns={(0, 0): first, (0, 1): second}), Fake())

        original = zparq_output(result(FLAT_Z, other))
        self.assertEqual(original, zparq_output(result(FLAT_Z, other)))
        # Changing the values of either column changes the recorded output.
        self.assertNotEqual(original, zparq_output(result({**FLAT_Z, "values": ["1", None, "1", "1"]}, other)))
        self.assertNotEqual(original, zparq_output(result(FLAT_Z, {**other, "values": ["1", None, "1", "1"]})))


class DumpColumns(unittest.TestCase):
    def test_each_column_reads_back_its_own_line(self):
        # The first path's characters take three bytes each, so offsets that counted
        # characters would start the second line's read inside the first line.
        lines = [{"group": 0, "column": 1, "path": ["日本"], "values": ["01"]},
                 {"group": 1, "column": 0, "path": ["é", "ü"], "values": [None, "02"]}]
        script = ("import json, sys\n"
                  f"for line in {lines!r}:\n"
                  "    sys.stdout.buffer.write(json.dumps(line, ensure_ascii=False).encode() + b'\\n')\n")
        run = Run([sys.executable, "-c", script], timeout=60)
        self.assertEqual(run.status, "ok")
        self.assertEqual(sorted(run.columns), [(0, 1), (1, 0)])
        # Read in the other order, each key still returns its own line.
        self.assertEqual(run.columns[(1, 0)], lines[1])
        self.assertEqual(run.columns[(0, 1)], lines[0])
        self.assertIsNone(run.columns.get((2, 0)))


class Judge(unittest.TestCase):
    def test_malformed_dump_output_is_a_crash_of_that_reader(self):
        self.assertEqual(Run([sys.executable, "-c", "print('not json')"], timeout=60).status, "crash")
        self.assertEqual(Run([sys.executable, "-c", "print('{\"group\": 0}')"], timeout=60).status, "crash")
        self.assertEqual(Run([sys.executable, "-c", "print('[1]')"], timeout=60).status, "crash")

    def test_rules_never_excuse_crash_or_differ(self):
        rules = [("*", "-", "everything")]
        for outcome in ("crash", "differ"):
            result = FileResult.__new__(FileResult)
            result.outcome, result.details, result.zparq = outcome, [], Fake(columns={})
            self.assertFalse(explained(result, rules, None))


class ConformanceOverrides(unittest.TestCase):
    def run_conformance(self, recorded, overrides=None):
        """Runs the conformance command over one corpus file whose outcome is pass."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            corpus = root / "corpus"
            corpus.mkdir()
            (corpus / "a.parquet").write_bytes(b"")
            expected = root / "expected.tsv"
            expected.write_text(recorded)
            override_path = None
            if overrides is not None:
                override_path = root / "expected-record.tsv"
                override_path.write_text(overrides)
            args = argparse.Namespace(corpus=corpus, expected=expected, overrides=override_path, bless=False, zparq_layout="spaced", timeout=60)
            result = FileResult(corpus / "a.parquet", Fake(), Fake())
            with patch("oracles.check_file", return_value=result), redirect_stdout(io.StringIO()) as output:
                status = cmd_conformance(args)
            return status, output.getvalue()

    def test_matching_recorded_outcome_passes(self):
        status, _ = self.run_conformance("a.parquet\tpass\t\n")
        self.assertEqual(status, 0)

    def test_stale_override_fails_the_file(self):
        status, output = self.run_conformance("a.parquet\tpass\t\n", "a.parquet\tdiffer\tno longer true\n")
        self.assertEqual(status, 1)
        self.assertIn("pass (recorded differ)", output)

    def test_current_override_replaces_the_recorded_outcome(self):
        status, _ = self.run_conformance("a.parquet\tdiffer\t\n", "a.parquet\tpass\tthe default reader reads it\n")
        self.assertEqual(status, 0)


if __name__ == "__main__":
    unittest.main()
