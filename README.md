# SQL Query Plan Analysis - Index Selection Experiment

A reproducible Python project that uses SQLite's real query planner to compare a lookup before and after adding a secondary index. It is a small database-engineering experiment, not a PostgreSQL benchmark or a production workload.

## What it demonstrates

- Creates an in-memory `sales` table and loads deterministic synthetic rows.
- Runs a parameterized lookup on `customer_id`.
- Captures the database's `EXPLAIN QUERY PLAN` output before and after creating `idx_sales_customer_id`.
- Confirms that the query returns the same records before and after the index is added.
- Exposes the experiment through a JSON-producing command-line interface.

## Requirements

- Python 3.10+
- No runtime dependencies beyond the Python standard library (`sqlite3` is included with Python).

## Run from a source checkout

```bash
python main.py --rows 20000
```

Choose a different deterministic dataset size or lookup key:

```bash
python main.py --rows 50000 --seed 7 --customer-id 12
```

The JSON report includes the row count, matching-record counts, result-parity flag, and plan steps before and after index creation. The default workload should show a table scan before the index and an index search after it; very small tables may lead SQLite to choose a scan even when an index exists.

## Install as a command

```bash
python -m pip install -e .
query-plan-demo --rows 20000
```

## Tests

```bash
python -m unittest discover -s tests -v
```

Tests cover deterministic data generation, invalid row counts, plan inspection, before/after result parity, missing lookup keys, and CLI output. All tests run without a database server, network access, or privileged permissions.

## Project layout

```text
src/queryplan/engine.py  SQLite schema, deterministic data, and query-plan experiment
src/queryplan/demo.py   CLI and JSON report
main.py                 Source-checkout launcher
tests/                  Unit and CLI tests
docs/architecture.md    Data model, execution flow, and limitations
```

A deterministic example report is checked in at [docs/sample-output.json](docs/sample-output.json).

## Scope and limitations

This project uses SQLite specifically. It does not implement PostgreSQL query planning, distributed query execution, web crawling, or production-scale ingestion. `EXPLAIN QUERY PLAN` details can vary between SQLite versions; tests assert meaningful plan fragments rather than the complete output string. Runtime measurements are intentionally not reported as fixed performance claims because they depend on the machine and dataset.
