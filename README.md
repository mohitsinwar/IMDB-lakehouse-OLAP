# IMDb Lakehouse → OLAP Pipeline

A local pipeline that ingests the IMDb dataset, cleans and partitions it with PySpark into a Parquet lake, then loads it into ClickHouse for sub-second analytical queries.

```
Kaggle IMDB data(name.basics / title.akas / title.basics / title.principals / title.ratings)
        │
        ▼
  PySpark (docker: spark-master + spark-worker)
        │ 
        ▼
  Parquet lake, Snappy
        │
        ▼
  ClickHouse (MergeTree, same partition key)
        │
        ▼
  Analyst queries — milliseconds instead of seconds
```

## 1. Prerequisites

- Docker & Docker Compose
- Python 3.9+ on the host (recommended for running helper scripts outside
  the Spark containers)
- A Kaggle account and API token or you can download the data zip file from site([Dataset Link](https://www.kaggle.com/datasets/ashirwadsangwan/imdb-dataset)).

## 2. Files included

- `docker-compose.yml` — launches Spark (master + worker) and ClickHouse
- `jobs/etl_job.py` — PySpark ETL job (reads `data/raw`, writes `data/lake`)
- `jobs/benchmark.py` — compares Spark and ClickHouse query timings
- `olap/load_to_olap.py` — loads Parquet lake into ClickHouse using `file()`
- `olap/ddl/01_create_tables.sql` — ClickHouse table DDL executed by the ClickHouse image on first boot

## 3. Get the data

1. Install requirements on your host (optional, for helper scripts):
```bash
pip install -r requirements.txt

# below steps only if you haven't downloaded the zip file manually
# Place your Kaggle API token first:
mkdir -p ~/.kaggle
mv /path/to/kaggle.json ~/.kaggle/kaggle.json
chmod 600 ~/.kaggle/kaggle.json

# download and unzip the dataset into data/raw/
kaggle datasets download -d ashirwadsangwan/imdb-dataset -p data/raw --unzip
```

These files `name.basics.tsv`, `title.akas.tsv`, `title.basics.tsv`, `title.principals.tsv`, and `title.ratings.tsv` will be created into `data/raw/` folder.

## 4. Run cluster

```bash
docker compose up -d
```

- Spark master UI: http://localhost:8080
- ClickHouse HTTP: http://localhost:8123 (try `curl http://localhost:8123/ping` in terminal to check clickhouse is running or not)

`olap/ddl/01_create_tables.sql` runs automatically on ClickHouse's first
boot and creates the `imdb` database and mentioned tables in sql file.

## 5. Run the ETL job

This job reads TSVs from the mounted `data/raw` and writes cleaned Parquet to `data/lake` (mounted into ClickHouse as `user_files/lake`).

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/etl_job.py
```

Output locations:
- `data/lake/titles/` (partitioned by `titleType`, `decade`)
- `data/lake/title_akas/`
- `data/lake/title_principals/`
- `data/lake/name_basics/`


## 6. Load parquet file data into ClickHouse

The loader instructs ClickHouse to read Parquet files directly from the mounted `data/lake` volume. Do not edit the DDL unless you know the consequences for MergeTree schemas.

Run from your host (ClickHouse client library will talk over HTTP):

```bash
python olap/load_to_olap.py
```

This has ClickHouse read the mounted Parquet files itself (`file()` table function with `use_hive_partitioning`) rather than piping rows through Python the realistic pattern once data volumes increases.

Security note: the loader uses `file()` paths that assume the ClickHouse container has `./data/lake` mounted at `/var/lib/clickhouse/user_files/lake` (see `docker-compose.yml`).

## 7. Benchmarking (Spark vs ClickHouse)

Install `clickhouse-connect` inside the Spark container with a Python version compatible package. Example (from host):

```bash
docker exec spark-master python3 -m pip install clickhouse-connect==0.7.18
```

Securely supply the ClickHouse password at runtime (do NOT hardcode it in files):

```bash
# preferred: set in shell and pass the env var to docker exec
export CLICKHOUSE_PASSWORD=your_password_here
docker exec -e CLICKHOUSE_PASSWORD spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/benchmark.py
```

Or pass it for a single command only:

```bash
docker exec -e CLICKHOUSE_PASSWORD=your_password_here spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/benchmark.py
```

## 8. Add variables value in .env file

```
  CLICKHOUSE_HOST=localhost
  CLICKHOUSE_PORT=8123
  CLICKHOUSE_USER=default
  CLICKHOUSE_PASSWORD="your_password"
  CLICKHOUSE_DB=default
```

## Partitioning strategy

`titleType` (movie / tvSeries / short ...) is the dominant filter in most cases, also questions as ("how are TV series rated vs movies"), and `decade`covers the time-series angle ("ratings trend over the 2000s"). Both are low-cardinality and align with how ClickHouse's `MergeTree` prunes parts, so the same partition key is reused on the OLAP side — a query constrained on either column skips whole partitions instead of scanning everything.

## Why ClickHouse as the OLAP engine

- **Columnar + vectorized execution** — built for exactly this shape of query (aggregate over millions of rows, few columns touched).
- **Native Parquet support** — `file()`/`s3()` table functions read Parquet directly, so the load step is a single `INSERT ... SELECT` rather than a bespoke loader.
- **MergeTree** gives partition pruning and a sorted primary index for free once the `ORDER BY` matches the query pattern, without needing a separate indexing step.
- **Operationally light** — one Docker image, no ZooKeeper/coordinator cluster to stand up, which matters for a "runs locally" requirement.

Below are actual numbers here after running `benchmark.py` against kaggle imdb dataset size.
> Spark parquet scan: `10.486s` — ClickHouse: `0.974s` — **~11x faster**

## Repo layout

```
docker-compose.yml       # Spark master/worker + ClickHouse
jobs/etl_job.py          # PySpark: clean, join, partition, write Parquet
jobs/benchmark.py        # Spark-vs-ClickHouse timing comparison
olap/ddl/01_create_tables.sql   # ClickHouse schema
olap/load_to_olap.py     # Parquet lake -> ClickHouse loader
data/raw/                # downloaded IMDb TSVs (gitignored)
data/lake/               # Parquet lake output (gitignored)
PROMPTS.md               # LLM prompts used while building this, per challenge notes
```