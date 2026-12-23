"""Run the query-plan demo from a source checkout without installing it."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from queryplan.demo import main


if __name__ == "__main__":
    main()
