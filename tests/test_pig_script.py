"""The generated Pig script: batch ids, in-engine counts, end-of-input anchors (no Pig/Hadoop needed)."""
import unittest

from etl.pipelines import pig_pipeline as pp


class PigScriptTest(unittest.TestCase):
    def setUp(self):
        self.script = pp._build_script(["/in/00_a", "/in/01_b"], [0, 1000], "/out/run", "/tmp/loader.jar", 250_000)

    def test_all_placeholders_are_filled(self):
        for token in ("$OUT_", "__BATCH_SIZE__"):
            self.assertNotIn(token, self.script)

    def test_batch_id_uses_the_batch_size(self):
        self.assertIn("(line_number - 1L) / 250000L", self.script)

    def test_counts_are_stored_in_pig(self):
        for name in ("meta_lines", "meta_valid"):
            self.assertIn(f"STORE {name} INTO '/out/run/{name}'", self.script)

    def test_regexes_end_at_end_of_input_not_at_a_line_terminator(self):
        self.assertNotIn("$',", self.script)
        self.assertEqual(self.script.count("\\\\z',"), 10)

    def test_extra_fields_are_carried_to_the_queries(self):
        dated = self.script[self.script.index("dated = FOREACH"):self.script.index("-- Q1")]
        for field in ("batch_id", "timestamp", "method", "protocol"):
            self.assertIn(field, dated)


if __name__ == "__main__":
    unittest.main()
