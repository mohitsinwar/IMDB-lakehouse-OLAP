"""
Loads the partitioned Parquet lake (written by jobs/etl_job.py) into
ClickHouse. This version verifies each Parquet sink, truncates the
corresponding ClickHouse table before loading to avoid duplicate inserts,
and prints diagnostics.
"""
import os
from dotenv import load_dotenv
import clickhouse_connect

load_dotenv()

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 8123))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")


def get_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )


def _file_row_count(client, path):
    try:
        res = client.query(f"SELECT count() FROM file('{path}', Parquet)")
        return int(res.result_rows[0][0]) if res and res.result_rows else 0
    except Exception as e:
        print(f"warning: could not read file path {path}: {e}")
        return 0


def _truncate_table(client, table_name):
    try:
        client.command(f"TRUNCATE TABLE {table_name}")
    except Exception as e:
        print(f"warning: could not truncate {table_name}: {e}")


def load_titles(client):
    client.command("SET use_hive_partitioning = 1")
    path = "lake/titles/**/*.parquet"
    rows = _file_row_count(client, path)
    print(f"title parquet row estimate: {rows}")
    if rows == 0:
        print("no title parquet files found; skipping titles load")
        return
    _truncate_table(client, "imdb.titles")
    client.command(
        f"""
        INSERT INTO imdb.titles
        SELECT
            tconst, titleType, primaryTitle, originalTitle, isAdult,
            startYear, endYear, runtimeMinutes, genres,
            averageRating, numVotes, decade
        FROM file('{path}', Parquet)
        """
    )


def load_name_basics(client):
    path = "lake/name_basics/*.parquet"
    rows = _file_row_count(client, path)
    print(f"name_basics parquet row estimate: {rows}")
    if rows == 0:
        print("no name_basics parquet files found; skipping load")
        return
    _truncate_table(client, "imdb.name_basics")
    client.command("SET use_hive_partitioning = 1")
    client.command(
        f"""
        INSERT INTO imdb.name_basics
        SELECT
            nconst, primaryName, birthYear, deathYear,
            primaryProfession, knownForTitles
        FROM file('{path}', Parquet)
        """
    )


def load_title_akas(client):
    path = "lake/title_akas/*.parquet"
    rows = _file_row_count(client, path)
    print(f"title_akas parquet row estimate: {rows}")
    if rows == 0:
        print("no title_akas parquet files found; skipping load")
        return
    _truncate_table(client, "imdb.title_akas")
    client.command("SET use_hive_partitioning = 1")
    client.command(
        f"""
        INSERT INTO imdb.title_akas
        SELECT
            titleId, ordering, title, region, language,
            types, attributes, isOriginalTitle
        FROM file('{path}', Parquet)
        """
    )


def load_title_principals(client):
    path = "lake/title_principals/*.parquet"
    rows = _file_row_count(client, path)
    print(f"title_principals parquet row estimate: {rows}")
    if rows == 0:
        print("no title_principals parquet files found; skipping load")
        return
    _truncate_table(client, "imdb.title_principals")
    client.command("SET use_hive_partitioning = 1")
    client.command(
        f"""
        INSERT INTO imdb.title_principals
        SELECT
            tconst, ordering, nconst, category, job, characters
        FROM file('{path}', Parquet)
        """
    )


def main():
    client = get_client()

    load_titles(client)
    load_name_basics(client)
    load_title_akas(client)
    load_title_principals(client)

    titles_count = client.command("SELECT count() FROM imdb.titles")
    names_count = client.command("SELECT count() FROM imdb.name_basics")
    akas_count = client.command("SELECT count() FROM imdb.title_akas")
    principals_count = client.command("SELECT count() FROM imdb.title_principals")

    print(f"imdb.titles loaded:          {titles_count}")
    print(f"imdb.name_basics loaded:     {names_count}")
    print(f"imdb.title_akas loaded:      {akas_count}")
    print(f"imdb.title_principals loaded: {principals_count}")


if __name__ == "__main__":
    main()