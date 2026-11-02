"""Negative controls for oracles.py: a comparator that cannot see a changed
value, a moved null, changed levels, or a crash would pass everything."""

import copy
import unittest

from oracles import FileResult, compare_column, explained, mutate_bytes

import random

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


class Mutate(unittest.TestCase):
    def test_cases_are_reproducible(self):
        data = bytes(range(256)) * 4
        self.assertEqual(mutate_bytes(data, random.Random("1:5")), mutate_bytes(data, random.Random("1:5")))

    def test_rules_never_excuse_crash_or_differ(self):
        rules = [("*", "-", "everything")]
        for outcome in ("crash", "differ"):
            result = FileResult.__new__(FileResult)
            result.outcome, result.details = outcome, []
            self.assertFalse(explained(result, rules, None))


if __name__ == "__main__":
    unittest.main()
