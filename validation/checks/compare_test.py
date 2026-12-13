"""Negative controls for ordered physical-value comparison."""

import unittest
import io
import json
import struct
import tempfile
import uuid
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from single_thread import connect
import pyarrow as pa
import pyarrow.parquet as pq
from compare_pyarrow import compare_rows, exit_status, expected_leaves, physical_values, unscaled_decimal, validate_block, validate_column
from equality import equal_array, equal_values, row_difference
from real_data import selected_rows
from record_identity import first_difference


class ComparisonTests(unittest.TestCase):
    def test_ingestion_comparison_checks_schema_null_positions_and_float_bits(self):
        expected = pa.table({"n": pa.array([1, None, 2], pa.int32())})
        self.assertTrue(equal_values(expected, expected))
        for actual in (pa.table({"n": pa.array([2, None, 1], pa.int32())}),
                       pa.table({"n": pa.array([None, 1, 2], pa.int32())}),
                       pa.table({"n": pa.array([1, None, 2], pa.int64())}),
                       expected.slice(0, 2), expected.select([])):
            self.assertFalse(equal_values(expected, actual))
        def floats(first, second):
            array = pa.Array.from_buffers(pa.float32(), 2, [None, pa.py_buffer(struct.pack("<II", first, second))])
            return pa.table({"f": array})
        expected = floats(0x7F800001, 0x80000000)
        self.assertTrue(equal_values(expected, expected))
        self.assertFalse(equal_values(expected, floats(0x7FC00001, 0x80000000)))
        self.assertFalse(equal_values(expected, floats(0x7F800001, 0)))

    def test_record_stream_rejects_dropped_reordered_and_changed_rows(self):
        output = pa.BufferOutputStream()
        pq.write_table(pa.table({"x": pa.array([1, 2], pa.int32())}), output)
        reference = pq.ParquetFile(pa.BufferReader(output.getvalue()))
        args = SimpleNamespace(dump=Path("unused"), timeout=30)
        records = [{"group": 0, "column": 0, "row": row, "physical": 1, "path": ["x"],
                    "rows": 1, "entries": 1, "nulls": 0, "values": [value],
                    "definition_levels": None, "repetition_levels": None}
                   for row, value in enumerate(("01000000", "02000000"))]
        end = {"group": 0, "column": 0, "end": 2}

        def run(sequence):
            payload = "".join(json.dumps(record) + "\n" for record in sequence)
            def process(*args, **kwargs):
                result = Mock()
                result.stdout = io.StringIO(payload)
                result.wait.return_value = 0
                result.poll.return_value = 0
                return result
            with patch("dumps.subprocess.Popen", side_effect=process):
                return compare_rows(Path("unused"), args, reference)

        self.assertEqual(run([*records, end]), (4, 0))
        for sequence in ([records[0], end], [records[1], records[0], end],
                         [{**records[0], "values": [None], "nulls": 1}, records[1], end],
                         [records[0], records[0], end], [*records, {**end, "end": 1}]):
            with self.assertRaises(ValueError):
                run(sequence)

    def test_row_difference_counts_a_changed_row_in_both_directions(self):
        with tempfile.TemporaryDirectory() as directory:
            first, second = Path(directory, "a.parquet"), Path(directory, "b.parquet")
            pq.write_table(pa.table({"x": pa.array([1, 2, 2], pa.int32())}), first)
            pq.write_table(pa.table({"x": pa.array([1, 2, 2], pa.int32())}), second)
            connection = connect()
            self.assertEqual(row_difference(connection, first, second), 0)
            pq.write_table(pa.table({"x": pa.array([1, 2, 3], pa.int32())}), second)
            self.assertEqual(row_difference(connection, first, second), 2)
            self.assertEqual(row_difference(connection, first, second, '"x"'), 2)

    def test_decimal_conversion_preserves_more_than_context_precision(self):
        self.assertEqual(unscaled_decimal(Decimal("123456789012345678901234567890123456.78"), 2), 12345678901234567890123456789012345678)
        self.assertEqual(unscaled_decimal(Decimal("-1.25"), 2), -125)
    def test_float_comparison_sees_the_sign_of_zero(self):
        self.assertTrue(pa.array([-0.0]).equals(pa.array([0.0])))
        self.assertFalse(equal_array(pa.array([-0.0]), pa.array([0.0])))
        self.assertFalse(equal_values(pa.table({"f": [-0.0]}), pa.table({"f": [0.0]})))
        self.assertTrue(equal_array(pa.array([-0.0]), pa.array([-0.0])))

    def test_byte_array_decimal_compares_its_value_at_any_stored_width(self):
        column = SimpleNamespace(path="d", physical_type="BYTE_ARRAY", logical_type=SimpleNamespace(type="DECIMAL"))
        expected = ["-125", "1"]
        self.assertEqual(list(physical_values(pa.array([Decimal("-1.25"), Decimal("0.01")], pa.decimal128(5, 2)), column)), expected)
        record = {"offset": 0, "physical": 6, "path": ["d"], "values": ["ff83", "000001"]}
        self.assertEqual(validate_block(record, 0, iter(expected), column), 2)
        with self.assertRaises(ValueError):
            validate_block({**record, "values": ["ff84", "000001"]}, 0, iter(expected), column)

    def test_int96_is_compared_as_arrow_cpp_nanoseconds(self):
        column = SimpleNamespace(path="t", physical_type="INT96")
        def stored(nanos, days):
            return struct.pack("<QI", nanos, days).hex()
        # Day 2440588 is the Unix epoch. 2440588 + 200000 lies past 2262, where
        # Arrow C++'s 64-bit nanosecond count wraps; PyArrow returns the wrapped value.
        wrapped = (200_000 * 86_400_000_000_000 + 5 + (1 << 63)) % (1 << 64) - (1 << 63)
        array = pa.array([1, wrapped], pa.timestamp("ns"))
        expected = list(physical_values(array, column))
        record = {"offset": 0, "physical": 3, "path": ["t"], "values": [stored(1, 2_440_588), stored(5, 2_640_588)]}
        self.assertEqual(validate_block(record, 0, iter(expected), column), 2)
        with self.assertRaises(ValueError):
            validate_block({**record, "values": [stored(1, 2_440_588), stored(6, 2_640_588)]}, 0, iter(expected), column)
        # Arrow C++ reads Julian day 0 as the epoch, whatever its nanoseconds.
        zero = {"offset": 0, "physical": 3, "path": ["t"], "values": [stored(5, 0)]}
        self.assertEqual(validate_block(zero, 0, iter(list(physical_values(pa.array([0], pa.timestamp("ns")), column))), column), 1)

    def test_a_string_that_is_not_utf8_compares_its_bytes(self):
        array = pa.Array.from_buffers(pa.string(), 1, [None, pa.py_buffer(struct.pack("<ii", 0, 2)), pa.py_buffer(b"\xb3a")])
        column = SimpleNamespace(physical_type="BYTE_ARRAY")
        self.assertEqual(list(physical_values(array, column)), ["b361"])

    def test_uuid_is_compared_as_its_sixteen_bytes(self):
        value = uuid.UUID(int=0x0123456789ABCDEF)
        array = pa.ExtensionArray.from_storage(pa.uuid(), pa.array([value.bytes], pa.binary(16)))
        column = SimpleNamespace(physical_type="FIXED_LEN_BYTE_ARRAY", length=16)
        self.assertEqual(list(physical_values(array, column)), [value.bytes.hex()])

    def test_nested_reference_distinguishes_null_empty_and_null_element(self):
        table = pa.table({"x": pa.array([None, [], [None], [1, None, 2], [3]], pa.list_(pa.int32()))})
        column = SimpleNamespace(max_definition_level=3, max_repetition_level=1, physical_type="INT32")
        schema = SimpleNamespace(column=lambda index: column)
        leaf = expected_leaves(table, schema)[0]
        self.assertEqual(leaf["definitions"], [0, 1, 2, 3, 2, 3, 3])
        self.assertEqual(leaf["repetitions"], [0, 0, 0, 0, 1, 1, 0])
        self.assertEqual(leaf["values"], [None, "01000000", None, "02000000", "03000000"])
        record = {"physical": 1, "rows": 5, "values": leaf["values"], "entries": 7, "nulls": 4,
                  "definition_levels": leaf["definitions"], "repetition_levels": leaf["repetitions"]}
        validate_column(record, leaf, 5)
        for changes in ({"definition_levels": [1, 0, 2, 3, 2, 3, 3]}, {"repetition_levels": [0, 0, 0, 1, 0, 1, 0]}, {"rows": 4}, {"physical": 2}):
            with self.assertRaises(ValueError):
                validate_column({**record, **changes}, leaf, 5)

    def test_dense_record_holds_only_the_present_values(self):
        table = pa.table({"x": pa.array([None, [], [None], [1, None, 2], [3]], pa.list_(pa.int32()))})
        column = SimpleNamespace(max_definition_level=3, max_repetition_level=1, physical_type="INT32")
        leaf = expected_leaves(table, SimpleNamespace(column=lambda index: column))[0]
        dense = {"physical": 1, "rows": 5, "values": ["01000000", "02000000", "03000000"], "entries": 7, "nulls": 4,
                 "definition_levels": leaf["definitions"], "repetition_levels": leaf["repetitions"]}
        validate_column(dense, leaf, 5, dense=True)
        with self.assertRaises(ValueError):
            validate_column(dense, leaf, 5)
        with self.assertRaises(ValueError):
            validate_column({**dense, "values": [None, *dense["values"]]}, leaf, 5, dense=True)

    def test_rejects_wrong_values_and_null_positions(self):
        column = SimpleNamespace(path="x", physical_type="INT64")
        expected = ["0100000000000000", None, "0200000000000000"]
        record = {"offset": 0, "physical": 2, "path": ["x"], "values": expected}
        self.assertEqual(validate_block(record, 0, iter(expected), column), 3)
        for values in ([None, expected[0], expected[2]], [expected[2], None, expected[0]], expected + [None]):
            with self.assertRaises(ValueError):
                validate_block({**record, "values": values}, 0, iter(expected), column)

    def test_rejects_dropped_batches_and_wrong_schema(self):
        column = SimpleNamespace(path="x", physical_type="INT64")
        record = {"offset": 0, "physical": 2, "path": ["x"], "values": [None]}
        for changes in ({"offset": 1}, {"physical": 1}, {"path": ["y"]}, {"values": []}):
            with self.assertRaises(ValueError):
                validate_block({**record, **changes}, 0, iter([None]), column)

    def test_dump_identity_names_the_first_changed_line(self):
        dump = ['{"group":0,"column":0,"values":["01"]}', '{"group":0,"column":1,"values":["02"]}']
        self.assertIsNone(first_difference(dump, list(dump)))
        self.assertEqual(first_difference(dump, [dump[0], dump[1].replace("02", "03")]), "line 2 differs")
        self.assertEqual(first_difference(dump, dump[:1]), "2 lines, not 1")
        self.assertEqual(first_difference(dump[:1], dump), "1 lines, not 2")


class ExitStatusTests(unittest.TestCase):
    def test_a_run_that_checks_no_column_is_incomplete_not_a_pass(self):
        self.assertEqual(exit_status(0, 5, 0), 3)
        self.assertEqual(exit_status(0, 0, 0), 3)
        self.assertEqual(exit_status(4, 1, 0), 0)
        self.assertEqual(exit_status(0, 5, 1), 1)


class RealSelectionTests(unittest.TestCase):
    def test_a_tier_label_outside_the_tiers_and_an_empty_tier_are_problems(self):
        header = "file\tsource\tsha256\ttier\tuse_case\twriter\tcodec\trows\tfields\n"
        with tempfile.TemporaryDirectory() as directory:
            corpus = Path(directory, "corpus.tsv")
            expected = Path(directory, "expected.tsv")
            expected.write_text("a.parquet\tpass\t-\t-\nb.parquet\tpass\t-\t-\n")
            args = SimpleNamespace(corpus=corpus, expected=expected, tier="quick")

            corpus.write_text(header + "a.parquet\tu\th\tquick\tx\tw\tc\t1\t1\nb.parquet\tu\th\tquikc\tx\tw\tc\t1\t1\n")
            rows, problems = selected_rows(args)
            self.assertEqual(list(rows), ["a.parquet"])
            self.assertEqual(len(problems), 1)
            self.assertIn("b.parquet", problems[0])

            corpus.write_text(header + "c.parquet\tu\th\tfull\tx\tw\tc\t1\t1\n")
            rows, problems = selected_rows(args)
            self.assertEqual(rows, {})
            self.assertEqual(len(problems), 1)
            self.assertIn("no file in tier quick", problems[0])


if __name__ == "__main__":
    unittest.main()
