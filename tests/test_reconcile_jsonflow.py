import csv
import io
import json
import tempfile
import unittest
from pathlib import Path

from jsonflow_to_pyspark import JsonFlowConverter
from reconcile_jsonflow import _csv_report, reconcile

from test_jsonflow_to_pyspark import JsonFlowConverterTests


class ReconcileJsonFlowTests(unittest.TestCase):
    def setUp(self):
        fixture = JsonFlowConverterTests()
        fixture.setUp()
        self.config = fixture.config

    def _write_pair(self, script_text=None):
        temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_directory.cleanup)
        root = Path(temporary_directory.name)
        config_path = root / "sample.json"
        script_path = root / "sample_pyspark.py"
        config_path.write_text(json.dumps(self.config), encoding="utf-8")
        script = script_text or JsonFlowConverter(self.config, "sample").generate()
        script_path.write_text(script, encoding="utf-8")
        return config_path, script_path

    def test_generated_script_has_full_structural_coverage(self):
        config_path, script_path = self._write_pair()

        result = reconcile(config_path, script_path)

        self.assertEqual(result.failed, 0)
        self.assertEqual(result.coverage_percent, 100.0)
        self.assertTrue(any(check.category == "dependencies" for check in result.checks))
        self.assertTrue(any(check.category == "expressions" for check in result.checks))

    def test_missing_generated_expression_is_reported(self):
        generated = JsonFlowConverter(self.config, "sample").generate()
        tampered = generated.replace(
            "F.expr(_render_template('a.id = b.id')),\n", "", 1
        )
        config_path, script_path = self._write_pair(tampered)

        result = reconcile(config_path, script_path)

        failed_expressions = [
            check for check in result.checks
            if check.category == "expressions" and check.status == "fail"
        ]
        self.assertEqual(len(failed_expressions), 1)
        self.assertIn("joinExpression", failed_expressions[0].item)

    def test_changed_or_helper_is_reported(self):
        generated = JsonFlowConverter(self.config, "sample").generate()
        tampered = generated.replace(
            "return reduce(or_, conditions)",
            "return reduce(and_, conditions)",
            1,
        )
        config_path, script_path = self._write_pair(tampered)

        result = reconcile(config_path, script_path)

        failed_semantics = [
            check for check in result.checks
            if check.category == "predicate_semantics" and check.status == "fail"
        ]
        self.assertTrue(failed_semantics)

    def test_invalid_generated_python_is_rejected(self):
        config_path, script_path = self._write_pair("def broken(:\n")

        with self.assertRaisesRegex(ValueError, "Cannot parse generated script"):
            reconcile(config_path, script_path)

    def test_csv_report_contains_summary_and_individual_checks(self):
        config_path, script_path = self._write_pair()
        result = reconcile(config_path, script_path)

        rows = list(csv.DictReader(io.StringIO(_csv_report([result]))))

        self.assertEqual(rows[0]["record_type"], "summary")
        self.assertEqual(rows[0]["translation_coverage_percent"], "100.0")
        self.assertEqual(rows[1]["record_type"], "check")
        self.assertEqual(rows[1]["check_status"], "PASS")
        self.assertTrue(rows[1]["category"])


if __name__ == "__main__":
    unittest.main()
