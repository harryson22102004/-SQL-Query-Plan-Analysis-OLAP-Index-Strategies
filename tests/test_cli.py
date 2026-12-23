import json
import unittest
from contextlib import redirect_stdout
from io import StringIO

from queryplan.demo import main


class QueryPlanCliTests(unittest.TestCase):
    def test_cli_prints_json_experiment_report(self):
        output = StringIO()
        with redirect_stdout(output):
            main(["--rows", "500", "--customer-id", "999999"])
        report = json.loads(output.getvalue())
        self.assertEqual(report["row_count"], 500)
        self.assertEqual(report["rows_before_index"], 0)
        self.assertEqual(report["rows_after_index"], 0)
        self.assertIn("plan_before_index", report)
        self.assertIn("plan_after_index", report)

    def test_cli_rejects_non_positive_rows(self):
        with self.assertRaises(SystemExit) as error:
            main(["--rows", "0"])
        self.assertEqual(error.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
