# Architecture and Experiment Notes

## Data model

The experiment creates one `sales` table:

| Column | Type | Purpose |
|---|---|---|
| `id` | `INTEGER PRIMARY KEY` | Stable row identifier |
| `customer_id` | `INTEGER NOT NULL` | Lookup key; deliberately repeated across rows |
| `region` | `TEXT NOT NULL` | Small categorical dimension |
| `amount` | `REAL NOT NULL` | Synthetic transaction amount |
| `order_date` | `TEXT NOT NULL` | Synthetic ISO-like order date |

The data generator uses a local seeded random-number generator. The resulting dataset is repeatable for the same row count and seed.

## Query under test

```sql
SELECT *
FROM sales
WHERE customer_id = ?;
```

The parameter is bound through the DB-API rather than interpolated into SQL. First the query is explained and executed with no secondary index. The experiment then creates:

```sql
CREATE INDEX idx_sales_customer_id ON sales (customer_id);
```

The same parameterized query is explained and executed again. The report returns both query-plan detail lists and checks that the records returned in both cases are identical.

## Why query plans, not invented cost units

A hand-written parser or heuristic page-cost model can disagree with a real optimizer and is brittle around SQL syntax. SQLite's `EXPLAIN QUERY PLAN` provides observable plan steps from the actual engine. This project therefore exposes the engine's own selected operations rather than claiming to reproduce a PostgreSQL planner.

## Limitations

- The data is generated locally and is not sourced from a live crawler or customer dataset.
- The engine is SQLite, not PostgreSQL.
- The experiment is about a single-table equality lookup, not joins, parallel execution, or distributed storage.
- Plan wording and index choices can differ with SQLite version, table size, and statistics. Very small tables may lead SQLite to choose a scan even when an index exists.
- No fixed latency or percentage improvement is claimed.
