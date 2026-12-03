"""Validate and profile a few RetroSpeedLab speedrun runs before they are written."""

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType

from spark_data_quality import (
    AllowedValues,
    ColumnExists,
    HasType,
    InRange,
    MatchesRegex,
    NotNull,
    QualitySuite,
    UniqueKey,
    profile,
)

GAMES = frozenset({"comet_courier", "blinkwisp", "zenith_rush"})
ROUTE = r"^((-|[A-Z]+(\+[A-Z]+)*) [0-9]+\n)+$"


def main() -> None:
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("retrospeedlab-runs")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    try:
        runs = spark.createDataFrame(
            [
                ("comet_courier", 1, 1843, "- 30\nSTART 1\nRIGHT 53\nB+UP 1\n"),
                ("blinkwisp", 1, 2410, "START 1\nUP 40\nA 1\n"),
                ("zenith_rush", 1, 3120, "START 1\nUP 200\nB 12\n"),
            ],
            "game string, level int, frames long, route string",
        )
        suite = QualitySuite(
            "silver.runs",
            [
                ColumnExists("game"),
                HasType("level", IntegerType()),
                NotNull("game"),
                NotNull("level"),
                UniqueKey(("game", "level")),
                AllowedValues("game", GAMES),
                InRange("frames", min_value=1),
                MatchesRegex("route", ROUTE),
            ],
        )
        print(suite.validate(runs).model_dump_json(indent=2))
        print(profile(runs, ["frames", "game"], top_k=3).model_dump_json(indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
