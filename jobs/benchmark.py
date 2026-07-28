"""
Runs the same aggregation two ways and times each:
  1. Raw Spark reading directly from the Parquet lake (no cluster warm-up
     tricks — cold read each run, same as an analyst hitting the lake
     directly).
  2. The identical aggregation against ClickHouse over its MergeTree table.

Query: average rating and vote count per (titleType, decade) for movies
and tvSeries — a typical "slice by category and time" analyst question.

Run inside the Spark cluster so it can see both the lake and (via the
Docker network) ClickHouse:

    docker exec spark-master pip install clickhouse-connect
    docker exec -e CLICKHOUSE_PASSWORD="your_password" spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/benchmark.py

The ClickHouse leg uses clickhouse-connect over HTTP rather than JDBC to
keep the dependency footprint small.
"""

import time
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import clickhouse_connect

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 8123))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD")
if not CLICKHOUSE_PASSWORD:
    raise EnvironmentError(
        "CLICKHOUSE_PASSWORD environment variable is required to connect to ClickHouse."
    )

LAKE_DIR = "/opt/spark/data/lake"


def bench_spark():
    spark = SparkSession.builder.appName("imdb-benchmark-spark").getOrCreate()

    t0 = time.perf_counter()
    df = spark.read.parquet(f"{LAKE_DIR}/titles")
    result = (
        df.filter(F.col("titleType").isin("movie", "tvSeries"))
        .groupBy("titleType", "decade")
        .agg(
            F.avg("averageRating").alias("avg_rating"),
            F.sum("numVotes").alias("total_votes"),
        )
        .orderBy("titleType", "decade")
        .collect()
    )
    elapsed = time.perf_counter() - t0

    spark.stop()
    return elapsed, len(result)


def bench_clickhouse():
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )

    t0 = time.perf_counter()
    result = client.query(
        """
        SELECT titleType, decade,
               avg(averageRating) AS avg_rating,
               sum(numVotes) AS total_votes
        FROM imdb.titles
        WHERE titleType IN ('movie', 'tvSeries')
        GROUP BY titleType, decade
        ORDER BY titleType, decade
        """
    )
    elapsed = time.perf_counter() - t0

    return elapsed, len(result.result_rows)


def main():
    spark_time, spark_rows = bench_spark()
    ch_time, ch_rows = bench_clickhouse()

    print(f"Spark  (cold parquet scan): {spark_time:.3f}s, {spark_rows} rows")
    print(f"ClickHouse (MergeTree):     {ch_time:.3f}s, {ch_rows} rows")
    print(f"Speedup: {spark_time / ch_time:.1f}x")


if __name__ == "__main__":
    main()