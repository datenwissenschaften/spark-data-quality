"""The README example runs and prints exactly the outcome the README shows."""

import re
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from pyspark.sql import SparkSession

README = (Path(__file__).parents[2] / "README.md").read_text(encoding="utf-8")
EXAMPLE = re.compile(r"## Example\n.*?```python\n(.*?)```\n.*?```text\n(.*?)```", re.DOTALL)


def test_readme_example_prints_the_documented_gate_outcome(spark: SparkSession) -> None:
    example = EXAMPLE.search(README)
    assert example is not None
    printed = StringIO()
    with redirect_stdout(printed):
        exec(example.group(1), {})
    assert printed.getvalue() == example.group(2)
