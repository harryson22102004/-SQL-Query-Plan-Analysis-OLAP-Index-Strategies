"""Command-line entry point for the SQLite query-plan experiment."""

import argparse
import json
from collections.abc import Sequence

from .engine import run_index_experiment


def _positive_integer(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer") from error
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Compare SQLite query plans before and after adding an index."
    )
    parser.add_argument("--rows", type=_positive_integer, default=20000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--customer-id", type=int, default=1)
    args = parser.parse_args(argv)

    report = run_index_experiment(
        row_count=args.rows,
        seed=args.seed,
        customer_id=args.customer_id,
    )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
