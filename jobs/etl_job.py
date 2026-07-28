"""
etl_job.py
----------
Cleans and transforms the raw IMDb TSV dumps into Snappy-compressed
Parquet datasets.

The repository currently includes these raw TSV files:
- name.basics.tsv
- title.akas.tsv
- title.basics.tsv
- title.principals.tsv
- title.ratings.tsv

This job reads those files from data/raw and writes cleaned Parquet output
under /opt/spark/data/lake.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

RAW_DIR = "/opt/spark/data/raw"
LAKE_DIR = "/opt/spark/data/lake"

NULL_SENTINEL = "\\N"


def read_tsv(spark, path, schema):
    return (
        spark.read
        .option("sep", "\t")
        .option("header", True)
        .option("nullValue", NULL_SENTINEL)
        .schema(schema)
        .csv(path)
    )


def array_from_comma_string(column_name):
    return F.when(F.col(column_name).isNull(), F.array()).otherwise(F.split(F.col(column_name), ","))


def build_spark():
    return (
        SparkSession.builder
        .appName("imdb-lakehouse-etl")
        # Snappy is the Parquet default in Spark, set explicitly so it's
        # obvious this satisfies the "Snappy-compressed Parquet" requirement
        # rather than relying on a default that could change.
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def transform_titles(spark):
    basics_schema = StructType([
        StructField("tconst", StringType()),
        StructField("titleType", StringType()),
        StructField("primaryTitle", StringType()),
        StructField("originalTitle", StringType()),
        StructField("isAdult", StringType()),
        StructField("startYear", StringType()),
        StructField("endYear", StringType()),
        StructField("runtimeMinutes", StringType()),
        StructField("genres", StringType()),
    ])
    ratings_schema = StructType([
        StructField("tconst", StringType()),
        StructField("averageRating", DoubleType()),
        StructField("numVotes", IntegerType()),
    ])

    basics = read_tsv(spark, f"{RAW_DIR}/title.basics.tsv", basics_schema)
    ratings = read_tsv(spark, f"{RAW_DIR}/title.ratings.tsv", ratings_schema)

    basics_clean = (
        basics
        .withColumn("isAdult", F.col("isAdult").cast(IntegerType()))
        .withColumn("startYear", F.col("startYear").cast(IntegerType()))
        .withColumn("endYear", F.col("endYear").cast(IntegerType()))
        .withColumn("runtimeMinutes", F.col("runtimeMinutes").cast(IntegerType()))
        .withColumn("genres", array_from_comma_string("genres"))
        .filter(F.col("startYear").isNotNull() & F.col("titleType").isNotNull())
        .withColumn("decade", (F.floor(F.col("startYear") / 10) * 10).cast(IntegerType()))
    )

    joined = basics_clean.join(ratings, on="tconst", how="left")

    return joined


def transform_title_akas(spark):
    akas_schema = StructType([
        StructField("titleId", StringType()),
        StructField("ordering", StringType()),
        StructField("title", StringType()),
        StructField("region", StringType()),
        StructField("language", StringType()),
        StructField("types", StringType()),
        StructField("attributes", StringType()),
        StructField("isOriginalTitle", StringType()),
    ])

    akas = read_tsv(spark, f"{RAW_DIR}/title.akas.tsv", akas_schema)

    return (
        akas
        .withColumn("ordering", F.col("ordering").cast(IntegerType()))
        .withColumn("types", array_from_comma_string("types"))
        .withColumn("attributes", array_from_comma_string("attributes"))
        .withColumn("isOriginalTitle", F.col("isOriginalTitle").cast(IntegerType()))
    )


def transform_principals(spark):
    principals_schema = StructType([
        StructField("tconst", StringType()),
        StructField("ordering", StringType()),
        StructField("nconst", StringType()),
        StructField("category", StringType()),
        StructField("job", StringType()),
        StructField("characters", StringType()),
    ])

    principals = read_tsv(spark, f"{RAW_DIR}/title.principals.tsv", principals_schema)

    return principals.withColumn("ordering", F.col("ordering").cast(IntegerType()))


def transform_name_basics(spark):
    names_schema = StructType([
        StructField("nconst", StringType()),
        StructField("primaryName", StringType()),
        StructField("birthYear", StringType()),
        StructField("deathYear", StringType()),
        StructField("primaryProfession", StringType()),
        StructField("knownForTitles", StringType()),
    ])

    names = read_tsv(spark, f"{RAW_DIR}/name.basics.tsv", names_schema)

    return (
        names
        .withColumn("birthYear", F.col("birthYear").cast(IntegerType()))
        .withColumn("deathYear", F.col("deathYear").cast(IntegerType()))
        .withColumn("primaryProfession", array_from_comma_string("primaryProfession"))
        .withColumn("knownForTitles", array_from_comma_string("knownForTitles"))
    )


def write_parquet(df, path, partition_by=None):
    writer = df.write.mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)


def main():
    spark = build_spark()

    titles = transform_titles(spark)
    title_akas = transform_title_akas(spark)
    principals = transform_principals(spark)
    name_basics = transform_name_basics(spark)

    write_parquet(titles, f"{LAKE_DIR}/titles", partition_by=["titleType", "decade"])
    write_parquet(title_akas, f"{LAKE_DIR}/title_akas")
    write_parquet(principals, f"{LAKE_DIR}/title_principals")
    write_parquet(name_basics, f"{LAKE_DIR}/name_basics")

    print(f"titles written: {titles.count()}")
    print(f"title_akas written: {title_akas.count()}")
    print(f"title_principals written: {principals.count()}")
    print(f"name_basics written: {name_basics.count()}")

    spark.stop()


if __name__ == "__main__":
    main()