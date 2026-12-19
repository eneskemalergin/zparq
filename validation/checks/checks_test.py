"""Tests of the checks themselves: each has to notice what it is there for.

    checks_test.py --record-write BIN
"""

import argparse
import json
import math
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
import single_thread  # noqa: F401
import pyarrow as pa
import pyarrow.parquet as pq

import dumps
import stage_key
from arrow_values import alone, comparable, int96, leaves
from audit import audit
from equality import difference, equal_values
from filter_check import check as check_filters
from fuzz_check import explained
from pyarrow_child import PyArrow, ipc_verdict
from read_check import settled
from write_check import DEFAULTS


class Files(unittest.TestCase):
    record_write = None

    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir="/var/tmp")
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def program(self, name, text):
        """A program that does what a line of shell says."""
        path = self.folder / name
        path.write_text(f"#!/bin/sh\n{text}\n")
        path.chmod(0o755)
        return path


class Equality(unittest.TestCase):
    def test_layouts_are_alike(self):
        plain = pa.array(["a", None, "bcd"])
        for other in (plain.cast(pa.large_string()), plain.cast(pa.string_view()), plain.dictionary_encode()):
            self.assertIsNone(difference(plain, other))
            self.assertIn("type", difference(plain, other, exact=True))
        # What a null row of a struct hides is no value.
        hidden = [pa.StructArray.from_arrays([pa.array([1, value])], ["x"], mask=pa.array([False, True])) for value in (2, 3)]
        self.assertIsNone(difference(*hidden))

    def test_differences(self):
        nan, other_nan = (struct.unpack("<d", struct.pack("<Q", bits))[0] for bits in (0x7FF8000000000000, 0x7FF8000000000001))
        kind = pa.list_(pa.struct([("x", pa.float64())]))
        nested = [pa.array([[{"x": value}, None], None, []], kind) for value in (0.0, -0.0, nan, other_nan)]
        self.assertIsNone(difference(nested[2], nested[2]))
        pairs = [(nested[0], nested[1]), (nested[2], nested[3]), (nested[0], pa.array([[{"x": 0.0}], None, [None]], kind)), (nested[0], pa.array([[{"x": 0.0}, None], [], None], kind)),
                 (pa.array([1, 2]), pa.array([1, 2, 3])), (pa.array([1, None]), pa.array([1, 0])), (pa.array([1]), pa.array([1], pa.int32())), (pa.array([[1]]), pa.array([{"x": 1}]))]
        for left, right in pairs:
            self.assertIsNotNone(difference(left, right), (left, right))
        self.assertFalse(equal_values(pa.table({"a": [1]}), pa.table({"b": [1]})))
        self.assertFalse(equal_values(pa.table({"a": ["x"]}), pa.table({"a": pa.array(["x"], pa.large_string())}), pa.schema([("a", pa.string())])))


class Leaves(Files):
    def test_levels_and_values(self):
        kind = pa.struct([pa.field("n", pa.int32(), nullable=False), ("l", pa.list_(pa.string()))])
        table = pa.table({"m": pa.array([[("k", 1), ("q", None)], [], None], pa.map_(pa.string(), pa.int64())), "s": pa.array([{"n": 5, "l": ["x", None]}, None, {"n": 6, "l": []}], kind)})
        path = self.folder / "nested.parquet"
        pq.write_table(table, path)
        found = {leaf["path"]: (leaf["values"], leaf["definition_levels"], leaf["repetition_levels"]) for leaf in leaves(table, pq.ParquetFile(path).schema)}
        self.assertEqual(found, {
            "m.key_value.key": (["6b", "71"], [2, 2, 1, 0], [0, 1, 0, 0]),
            "m.key_value.value": (["0100000000000000"], [3, 2, 1, 0], [0, 1, 0, 0]),
            "s.n": (["05000000", "06000000"], [1, 0, 1], []),
            "s.l.list.element": (["78"], [4, 3, 0, 2], [0, 1, 0, 0]),
        })
        self.assertEqual(int96(struct.pack("<QI", 5, 2_440_589)), 86_400_000_000_005)

    def test_leaf_read_alone(self):
        def sure(name, kind):
            return pa.field(name, kind, nullable=False)
        pair = pa.struct([sure("a", pa.int32()), ("b", pa.string())])
        fields = [("lists", pa.list_(sure("element", pa.list_(sure("element", pair))))), ("maps", pa.list_(sure("element", pa.map_(pa.string(), pair)))), sure("s", pa.struct([sure("p", pair), ("q", pa.list_(pa.int8(), 2))]))]
        one, two = {"a": 1, "b": "x"}, {"a": 2, "b": None}
        table = pa.table({"lists": [[[one, two], []], None], "maps": [[[("k", one), ("l", None)], []], []], "s": [{"p": two, "q": [1, None]}, {"p": one, "q": [3, 4]}]}, pa.schema(fields))
        path = self.folder / "nested.parquet"
        pq.write_table(table, path)
        file = pq.ParquetFile(path)
        whole = leaves(file.read_row_group(0), file.schema)
        self.assertEqual([alone(file, 0, number) for number in range(len(whole))], whole)

    def test_verdicts(self):
        """PyArrow's verdict on a right column, a changed value, a moved null, and a column that it refuses."""
        path = self.folder / "flat.parquet"
        table = pa.table({"a": pa.array([1, None, 3]), "b": pa.array([True, False, None])})
        pq.write_table(table, path)
        schema = pq.ParquetFile(path).schema
        lines = [{**leaf, "group": 0, "column": number, "path": [leaf["path"]]} for number, leaf in enumerate(leaves(table, schema))]
        self.assertEqual(comparable(lines[0], schema.column(0)), leaves(table, schema)[0])
        for change, verdict in (({}, "agree"), ({"values": ["0100000000000000", "0400000000000000"]}, "differ"), ({"definition_levels": [1, 1, 0]}, "differ")):
            printed = self.program("dump", "cat <<'EOF'\n" + "\n".join(json.dumps({**{"group": 0, "column": line["column"], "path": line["path"]}, **line, **(change if line["column"] == 0 else {})}, separators=(",", ":")) for line in lines) + "\nEOF")
            pyarrow = PyArrow()
            self.assertEqual(pyarrow.verdicts(path, dumps.Dump(printed)), {(0, 0): verdict, (0, 1): "agree"})
            pyarrow.close()


LINE = '{"group":0,"column":%d,"path":["a"],"max_definition_level":0,"max_repetition_level":0,"values":["%s"],"physical":1,"rows":1,"definition_levels":[],"repetition_levels":[]}'
REFUSED = '{"group":0,"column":%d,"path":["a"],"error":"%s"}'


class Readings(Files):
    def reading(self, ours, theirs):
        """The reading of two programs, each of which prints lines, or does what a text says."""
        made = [dumps.Dump(self.program(name, said if isinstance(said, str) else "cat <<'EOF'\n" + "\n".join(said) + "\nEOF"), timeout=1) for name, said in (("ours", ours), ("theirs", theirs))]
        return dumps.Reading(*made)

    def test_outcomes(self):
        one, two = LINE % (0, "01"), LINE % (0, "02")
        for ours, theirs, outcome in (
            ([one], [one], "pass"), ([one], [two], "differ"), ([one, LINE % (1, "01")], [one], "differ"), ("kill -SEGV $$", [one], "crash"), ("exit 134", [one], "crash"), ("sleep 5", [one], "crash"),
            ("echo no column", [one], "crash"), ([one], "kill -ABRT $$", "peer-crash"), ([one], "exit 1", "peer-reject"), ("echo error: CorruptPage >&2; exit 1", [one], "zparq-reject:CorruptPage"),
            ("exit 1", "exit 1", "both-reject"), ([REFUSED % (0, "CorruptPage")], [one], "unsupported:CorruptPage"), ([one], [REFUSED % (0, "EOF")], "peer-column-error"),
            ([REFUSED % (0, "CorruptPage")], [REFUSED % (0, "EOF")], "both-column-error"),
        ):
            self.assertEqual(self.reading(ours, theirs).outcome, outcome, (ours, theirs))

    def test_a_written_table_settles_a_file(self):
        """Whatever parquet-rs reads, but not when PyArrow and the table differ, or a column is refused."""
        path = self.folder / "file.parquet"
        reading = self.reading([LINE % (0, "01"), LINE % (1, "01")], [LINE % (0, "02")])
        self.assertFalse(settled(path, reading, {(0, 0): "agree", (0, 1): "agree"}))
        path.with_suffix(".arrow").touch()
        for verdicts, right in ((["agree", "agree"], True), (["agree", "written"], True), (["agree", "differ"], False), (["agree", "refused"], False)):
            self.assertEqual(settled(path, reading, dict(zip([(0, 0), (0, 1)], verdicts))), right)
        self.assertFalse(settled(path, reading, None))
        refused = self.reading([LINE % (0, "01"), REFUSED % (1, "CorruptPage")], [LINE % (0, "01")])
        self.assertFalse(settled(path, refused, {(0, 0): "agree"}))

    def test_only_known_differences_are_explained(self):
        one, two, refused = LINE % (0, "01"), LINE % (0, "02"), REFUSED % (1, "CorruptPage")
        rules = [("unsupported:*", "-"), ("peer-reject", "utf8")]
        undamaged = self.reading([one, LINE % (1, "01")], [one]).zparq

        def judged(ours, theirs, verdict="agree", fields=()):
            reading = self.reading(ours, theirs)
            return explained(reading, rules, undamaged, lambda: verdict and dict.fromkeys(reading.zparq.readable(), verdict), lambda: set(fields))

        self.assertFalse(judged("exit 134", [one]))
        self.assertTrue(judged([one], [two]))
        self.assertFalse(judged([one], [two], "differ"))
        self.assertFalse(judged([one], [two], None))
        # A refusal that a rule names, with the other column as before, or read by PyArrow alike.
        self.assertTrue(judged([one, refused], [one, LINE % (1, "01")], "refused"))
        self.assertTrue(judged([two, refused], [two, LINE % (1, "01")]))
        self.assertFalse(judged([two, refused], [two, LINE % (1, "01")], "differ"))
        # No record holds a value of a column whose field the default reader refuses.
        self.assertTrue(judged([two, refused], [two, LINE % (1, "01")], "differ", ["a"]))
        self.assertFalse(judged([two], "exit 1", "refused"))
        self.assertTrue(judged([one], "exit 1", "refused"))

    def test_ipc(self):
        def stream(name, column):
            path = self.folder / name
            table = pa.table({"a": column})
            with pa.ipc.new_stream(str(path), table.schema) as writer:
                writer.write_table(table)
            return str(path)

        one = stream("one", pa.array([1, 2]))
        self.assertEqual(ipc_verdict(one, stream("same", pa.array([1, 2])))[0], "agree")
        self.assertEqual(ipc_verdict(one, stream("other", pa.array([1, 3])))[0], "differ")
        self.assertEqual(ipc_verdict(one, stream("type", pa.array([1, 2], pa.int32())))[0], "differ")
        broken = pa.StringArray.from_buffers(2, pa.py_buffer(struct.pack("<3i", 0, 9, 2)), pa.py_buffer(b"ab"))
        self.assertEqual(ipc_verdict(one, stream("broken", broken))[0], "invalid")


class Audit(Files):
    def test_options_and_values(self):
        source, path = self.folder / "source.parquet", self.folder / "written.parquet"
        table = pa.table({"n": pa.array([*range(3000), None]), "f": pa.array([*map(float, range(2999)), math.nan, None]), "t": pa.array([f"t{i % 9}" for i in range(3001)])})
        pq.write_table(table, source)
        subprocess.run([self.record_write, source, path, "--page-rows", "500"], check=True, capture_output=True)
        self.assertEqual(audit(path, DEFAULTS), [])
        for change in ({"compression": "snappy"}, {"page_version": "v2"}, {"checksums": False}, {"statistics": False}, {"page_index": False}, {"dictionary": "off"}, {"max_bound_bytes": 1}, {"columns": [{"path": "t", "encoding": "delta_byte_array"}]}):
            self.assertNotEqual(audit(path, {**DEFAULTS, **change}), [], change)
        # The same file with one bound changed, the greatest value of n in the footer.
        data = path.read_bytes()
        at = data.rindex(struct.pack("<q", 2999))
        path.write_bytes(data[:at] + struct.pack("<q", 2998) + data[at + 8:])
        self.assertNotEqual(audit(path, DEFAULTS), [])


class Filters(Files):
    def test_missing_rows(self):
        path = self.folder / "rows.parquet"
        pq.write_table(pa.table({"n": pa.array(range(100))}), path)
        said = "shift 2; n=0; for filter in \"$@\"; do printf '%s\\t0\\t0\\t{}\\n' $n; n=$((n + 1)); done"
        self.assertEqual(check_filters(self.program("all", said.format(100)), path, 8), ([], 0))
        faults, _ = check_filters(self.program("none", said.format(0)), path, 8)
        self.assertTrue(faults and all("are not read" in fault for fault in faults))
        faults, _ = check_filters(self.program("wrong", "echo 'FAIL\tcolumn 0 has other rows'; exit 1"), path, 8)
        self.assertEqual(len(faults), 1)


class StageKey(Files):
    def test_what_a_stage_reads(self):
        """A change to anything that a stage reads gives another key, and another output folder does not."""
        files = {"check.py": "import helper\n", "helper.py": "x = 1\n", "table.tsv": "a\t1\n", "data/one": "1\n"}
        (self.folder / "data").mkdir()
        for name, text in files.items():
            (self.folder / name).write_text(text)

        def key(output="/run/one", more=""):
            stage_key.content.cache_clear()
            return stage_key.key(output, [], [f"{self.folder}/check.py", "--table", f"{self.folder}/table.tsv", f"{self.folder}/data", f"{output}/logs", more])

        first = key()
        self.assertEqual(key("/run/two"), first)
        self.assertNotEqual(key(more="--rounds 3"), first)
        for name, text in files.items():
            (self.folder / name).write_text(text + "# changed\n")
            self.assertNotEqual(key(), first, name)
            (self.folder / name).write_text(text)
        self.assertEqual(key(), first)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--record-write", required=True)
    Files.record_write = parser.parse_args().record_write
    unittest.main(argv=sys.argv[:1])
