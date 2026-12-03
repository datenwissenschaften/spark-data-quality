# spark-data-quality

![A robot inspector at a scanner gate lets clean data blocks pass to the data lake and sets a cracked one aside](https://raw.githubusercontent.com/datenwissenschaften/spark-data-quality/main/assets/banner.webp)

[![CI](https://github.com/datenwissenschaften/spark-data-quality/actions/workflows/ci.yml/badge.svg)](https://github.com/datenwissenschaften/spark-data-quality/actions/workflows/ci.yml) [![PyPI](https://img.shields.io/pypi/v/pyspark-data-quality.svg)](https://pypi.org/project/pyspark-data-quality/) ![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg) ![PySpark 4](https://img.shields.io/badge/PySpark-4.x-E25A1C.svg) [![Last commit](https://img.shields.io/github/last-commit/datenwissenschaften/spark-data-quality)](https://github.com/datenwissenschaften/spark-data-quality/commits/main) [![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE) ![Ruff](https://img.shields.io/badge/lint-Ruff-D7FF64.svg) ![mypy](https://img.shields.io/badge/types-mypy-2A6DB2.svg) [![codecov](https://codecov.io/gh/datenwissenschaften/spark-data-quality/graph/badge.svg)](https://codecov.io/gh/datenwissenschaften/spark-data-quality)

**Bad rows stop at the gate, not in the dashboard.**

A broken load rarely fails loudly. A renamed key, a zero where a time belongs or a
half-written field lands in the table, and someone finds it days later as a wrong number on
a dashboard, after decisions were made on it. `spark-data-quality` checks a PySpark
DataFrame before you write it: you declare what the table must hold, it answers `PASS`,
`FAIL` or `ERROR` with the number of bad rows, and your pipeline refuses the write.

- **One Spark action per suite.** Every row check becomes a Spark SQL expression in one
  shared aggregation: no UDFs, no pandas, no source rows on the driver.
- **Reports you can keep.** Every result is a frozen Pydantic model with row counts,
  denominators and diagnostics that serializes to standard JSON for an audit table.
- **No silent guesses.** A missing column or an incompatible type is an `ERROR` with a
  diagnostic, never a pass; NULL and NaN follow documented, tested rules.
- **Small and typed.** Two dependencies, PySpark and Pydantic, and strict mypy. It runs on
  local Spark, Databricks or any managed Spark.

## Used in production by RetroSpeedLab

[RetroSpeedLab](https://www.retrospeedlab.com) is a game studio run by AI agents
([suite](https://github.com/datenwissenschaften/retro-speedlab-suite)): 24 original 8-bit
games and an AI that speedruns them live. Its lakehouse runs a suite of this library before
it writes any of 74 Delta tables, from speedrun splits and highscores to the arcade's
engagement events, and rows that fail it are never written:

```python
CHECKS = {
    "silver.highscores": [
        NotNull("id"),
        Unique("id"),
        NotNull("game"),
        NotNull("version"),
        InRange("frames", min_value=1),
    ],
    "silver.engagement_events": [
        *(NotNull(key) for key in ("surface", "item", "arm", "hour")),
        UniqueKey(("surface", "item", "arm", "hour")),
        AllowedValues("arm", frozenset({"fixed", "adaptive", "holdout"})),
        InRange("exposures", min_value=0),
        InRange("outcomes", min_value=0),
    ],
}


def check(table: str, rows: DataFrame) -> None:
    report = QualitySuite(name=table, checks=CHECKS[table]).validate(rows)
    if report.status is not CheckStatus.PASS:
        failed = [result.description for result in report.results if result.status is not CheckStatus.PASS]
        raise QualityFailure(f"{table} failed its quality gate: {'; '.join(failed)}")
```

Every report, passed or not, is appended as JSON to a quality-reports table, so a failed
gate is a row to query, not a log line to find.

## Example

A speedrun record must name a real game, a level, a positive frame count and a route the
replayer can read. Three of these five runs would poison the leaderboard:

```python
from pyspark.sql import SparkSession

from spark_data_quality import (
    AllowedValues,
    CheckStatus,
    InRange,
    MatchesRegex,
    NotNull,
    QualitySuite,
    UniqueKey,
)

spark = SparkSession.builder.getOrCreate()
runs = spark.createDataFrame(
    [
        ("comet_courier", 1, 1843, "- 30\nSTART 1\nRIGHT 53\nB+UP 1\n"),
        ("comet_courier", 2, 2210, "RIGHT 120\nA 14\n"),
        ("blinkwisp", 1, 0, "START 1\nUP 40\n"),
        ("Pip Express", 3, 2675, "RIGHT 96\nB 1\n"),
        ("zenith_rush", 1, 3120, "fly up and parry"),
    ],
    "game string, level int, frames long, route string",
)

suite = QualitySuite(
    name="silver.runs",
    checks=[
        NotNull("game"),
        NotNull("level"),
        UniqueKey(("game", "level")),
        AllowedValues("game", frozenset({"comet_courier", "blinkwisp", "zenith_rush"})),
        InRange("level", min_value=1),
        InRange("frames", min_value=1),
        MatchesRegex("route", r"^((-|[A-Z]+(\+[A-Z]+)*) [0-9]+\n)+$"),
    ],
)

report = suite.validate(runs)
print(report.status)
for result in report.results:
    if result.status is not CheckStatus.PASS:
        print(f"{result.description}: {result.affected_rows} of {result.evaluated_rows} rows")
```

```text
FAIL
Non-null values in column 'game' belong to the allowed set: 1 of 5 rows
Non-null values in column 'frames' are within the configured inclusive range: 1 of 5 rows
Non-null values in column 'route' match the configured pattern: 1 of 5 rows
```

The run of Pip Express carries the game's title instead of its slug, the Blinkwisp run
claims zero frames, and the Parry Swift route is prose. The whole suite costs one Spark
action, and `report.model_dump_json()` is the audit record.

## How it works

```mermaid
flowchart LR
    A[QualitySuite and typed checks] --> B[AggregationPlanner]
    B --> C[Schema-only results]
    B --> D[Shared aggregate expressions]
    D --> E[Spark DataFrame.agg]
    E --> F[One scalar Row on driver]
    C --> G[Result evaluator]
    F --> G
    G --> H[Pydantic SuiteReport]
```

Checks are immutable and validate their configuration when constructed. The planner
answers schema checks without a Spark action, deduplicates the metrics the other checks
need, and runs them all in one `DataFrame.agg`. Only that single aggregate row reaches
the driver. A suite is `ERROR` if any check is `ERROR`, otherwise `FAIL` if any check
fails, otherwise `PASS`.

| Check | Passes when | SQL NULL | NaN |
| --- | --- | --- | --- |
| `ColumnExists` | The top-level column is present | Not applicable | Not applicable |
| `HasType` | The Spark `DataType` is exactly equal | Not applicable | Not applicable |
| `NotNull` | No value is null | Fails | Not a null; passes |
| `Unique` | No non-null value repeats | Ignored | A value; repeated NaNs are duplicates |
| `UniqueKey` | No combination of key columns repeats | Rows with a null key are ignored | A value; repeated NaNs are duplicates |
| `InRange` | Values lie within the inclusive or exclusive bounds | Ignored | Always fails |
| `AllowedValues` | Values belong to the configured set | Ignored | Fails |
| `MatchesRegex` | Values match the Java regex (`rlike`) | Ignored | Non-string columns are `ERROR` |
| `RowCount` | The row count lies within the bounds | Not applicable | Not applicable |

On an empty DataFrame every value check passes with zero affected rows. The
[architecture notes](docs/architecture.md) give the exact semantics, the execution model
and the limitations.

The [walkthrough notebook](notebooks/data_quality_workflow.ipynb) profiles and gates a
synthetic day of RetroSpeedLab arcade sessions:

![Check outcomes for the notebook's synthetic arcade_sessions_ingest suite](docs/assets/data-quality-workflow/quality-results.png)

## Quickstart

```bash
pip install pyspark-data-quality
```

It needs Python 3.12, PySpark 4.0 or 4.1 and a JVM (CI uses Java 17). The import package
is `spark_data_quality`. Profile a table before you write its expectations:

```python
from spark_data_quality import profile

print(profile(runs, ["frames", "game"], top_k=5).model_dump_json(indent=2))
```

To check a pandas, Arrow, Polars or DuckDB frame, install the `fugue` extra
(`pip install "pyspark-data-quality[fugue]"`) and call
`spark_data_quality.fugue.validate(suite, frame)`. It converts the frame to Spark and runs
the same checks.

## Development

```bash
poetry install --with dev --extras fugue
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy
poetry run pytest
```

The tests start a real `local[2]` Spark session and need no network or credentials;
[`tests/integration/test_readme.py`](tests/integration/test_readme.py) runs the example
above. `make notebooks` re-runs the notebook and its figures with the `notebook` extra.

MIT © datenwissenschaften. Built by [Dr. Franke Datenwissenschaften](https://www.datenwissenschaften.com): AI agents and data platforms that run in production.
