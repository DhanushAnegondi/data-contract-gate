import argparse
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", required=True)
    parser.add_argument("--files", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    paths = Path(args.files).read_text().split()
    spark = (
        SparkSession.builder.appName(f"wiki-daily-{args.day}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    conf = spark.conf
    print(
        "spark",
        spark.version,
        conf.get("spark.sql.session.timeZone"),
        "ansi",
        conf.get("spark.sql.ansi.enabled"),
    )
    first = Window.partitionBy("event_id").orderBy("src_offset", "produced_at_ms")
    unique = spark.read.parquet(*paths).withColumn("n", F.row_number().over(first)).where("n = 1")
    daily = unique.groupBy("wiki").agg(
        F.count(F.lit(1)).alias("events"),
        F.sum(F.when(F.col("type") == "edit", 1).otherwise(0)).alias("edits"),
        F.sum(F.when(F.col("type") == "new", 1).otherwise(0)).alias("new_pages"),
        F.sum(F.when(F.col("bot"), 1).otherwise(0)).alias("bot_events"),
        F.count_distinct("editor_key").alias("distinct_editors"),
        F.sum(F.coalesce("length_new", F.lit(0)) - F.coalesce("length_old", F.lit(0))).alias(
            "bytes_delta"
        ),
    )
    cols = ["events", "edits", "new_pages", "bot_events", "distinct_editors", "bytes_delta"]
    daily.select("wiki", *[F.col(c).cast("long").alias(c) for c in cols]).coalesce(1).write.mode(
        "overwrite"
    ).parquet(args.out)
    spark.stop()


if __name__ == "__main__":
    main()
