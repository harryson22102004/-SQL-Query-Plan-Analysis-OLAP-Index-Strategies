import sqlite3
import unittest

from queryplan.engine import (
    explain_query_plan,
    initialize_database,
    run_index_experiment,
    seed_sales,
)


class QueryPlanEngineTests(unittest.TestCase):
    def test_seed_sales_is_deterministic(self):
        snapshots = []
        for _ in range(2):
            connection = sqlite3.connect(":memory:")
            initialize_database(connection)
            seed_sales(connection, row_count=25, seed=11)
            snapshots.append(
                connection.execute(
                    "SELECT id, customer_id, region, amount, order_date "
                    "FROM sales ORDER BY id"
                ).fetchall()
            )
            connection.close()
        self.assertEqual(snapshots[0], snapshots[1])
        self.assertEqual(len(snapshots[0]), 25)

    def test_seed_sales_rejects_non_positive_row_count(self):
        connection = sqlite3.connect(":memory:")
        initialize_database(connection)
        with self.assertRaises(ValueError):
            seed_sales(connection, row_count=0, seed=42)
        connection.close()

    def test_index_changes_table_scan_to_index_search(self):
        report = run_index_experiment(row_count=500, seed=7, customer_id=1)
        self.assertTrue(any("SCAN sales" in step for step in report["plan_before_index"]))
        self.assertTrue(any("SEARCH sales USING INDEX idx_sales_customer_id" in step
                            for step in report["plan_after_index"]))

    def test_query_results_match_before_and_after_index(self):
        report = run_index_experiment(row_count=500, seed=7, customer_id=1)
        self.assertEqual(report["rows_before_index"], report["rows_after_index"])
        self.assertGreater(report["rows_before_index"], 0)
        self.assertTrue(report["results_match"])

    def test_missing_customer_returns_zero_rows(self):
        report = run_index_experiment(row_count=500, seed=7, customer_id=999999)
        self.assertEqual(report["rows_before_index"], 0)
        self.assertEqual(report["rows_after_index"], 0)
        self.assertTrue(any("SEARCH sales USING INDEX" in step
                            for step in report["plan_after_index"]))

    def test_explain_query_plan_returns_step_descriptions(self):
        connection = sqlite3.connect(":memory:")
        initialize_database(connection)
        seed_sales(connection, row_count=100, seed=1)
        plan = explain_query_plan(
            connection,
            "SELECT * FROM sales WHERE customer_id = ?",
            (1,),
        )
        self.assertTrue(plan)
        self.assertTrue(all(isinstance(step, str) and step for step in plan))
        connection.close()


if __name__ == "__main__":
    unittest.main()
