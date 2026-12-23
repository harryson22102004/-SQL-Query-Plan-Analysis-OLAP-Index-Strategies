"""Build a reproducible SQLite workload and inspect its query plan."""

from __future__ import annotations

import random
import sqlite3
from collections.abc import Sequence


LOOKUP_SQL = "SELECT * FROM sales WHERE customer_id = ?"
INDEX_NAME = "idx_sales_customer_id"


def initialize_database(connection: sqlite3.Connection) -> None:
    """Create the sales table used by the experiment."""
    connection.execute(
        """
        CREATE TABLE sales (
            id INTEGER PRIMARY KEY,
            customer_id INTEGER NOT NULL,
            region TEXT NOT NULL,
            amount REAL NOT NULL,
            order_date TEXT NOT NULL
        )
        """
    )


def seed_sales(connection: sqlite3.Connection, row_count: int, seed: int) -> None:
    """Insert deterministic synthetic sales rows into an initialized database."""
    if row_count <= 0:
        raise ValueError("row_count must be greater than zero")

    generator = random.Random(seed)
    regions = ("APAC", "EMEA", "LATAM", "NA")
    customer_count = max(1, row_count // 10)
    rows = []
    for row_id in range(1, row_count + 1):
        rows.append(
            (
                row_id,
                ((row_id - 1) % customer_count) + 1,
                regions[(row_id - 1) % len(regions)],
                round(generator.uniform(5.0, 2500.0), 2),
                f"2026-{((row_id - 1) % 12) + 1:02d}-{((row_id - 1) % 28) + 1:02d}",
            )
        )

    connection.executemany(
        "INSERT INTO sales (id, customer_id, region, amount, order_date) "
        "VALUES (?, ?, ?, ?, ?)",
        rows,
    )
    connection.commit()


def explain_query_plan(
    connection: sqlite3.Connection,
    query: str,
    params: Sequence[object] = (),
) -> list[str]:
    """Return SQLite's human-readable EXPLAIN QUERY PLAN detail strings."""
    cursor = connection.execute(f"EXPLAIN QUERY PLAN {query}", tuple(params))
    return [str(row[3]) for row in cursor.fetchall()]


def run_index_experiment(
    row_count: int = 20000,
    seed: int = 42,
    customer_id: int = 1,
) -> dict[str, object]:
    """Compare one lookup before and after adding an index on customer_id."""
    if row_count <= 0:
        raise ValueError("row_count must be greater than zero")

    connection = sqlite3.connect(":memory:")
    try:
        initialize_database(connection)
        seed_sales(connection, row_count=row_count, seed=seed)

        params = (customer_id,)
        plan_before = explain_query_plan(connection, LOOKUP_SQL, params)
        rows_before = connection.execute(LOOKUP_SQL, params).fetchall()

        connection.execute(f"CREATE INDEX {INDEX_NAME} ON sales (customer_id)")
        plan_after = explain_query_plan(connection, LOOKUP_SQL, params)
        rows_after = connection.execute(LOOKUP_SQL, params).fetchall()

        return {
            "row_count": row_count,
            "customer_id": customer_id,
            "rows_before_index": len(rows_before),
            "rows_after_index": len(rows_after),
            "results_match": rows_before == rows_after,
            "plan_before_index": plan_before,
            "plan_after_index": plan_after,
        }
    finally:
        connection.close()
