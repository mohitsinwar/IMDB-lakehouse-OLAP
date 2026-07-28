# PROMPTS.md

This file records LLM prompts that were used while developing, code generating and debugging.

## Prompts used (examples)

- Inspect the PySpark ETL in `jobs/etl_job.py` and suggest improvements to casting, null handling, and partitioning to reduce Parquet file count and speed up downstream reads.

- create the `load_name_basics`, `load_title_akas`, `load_title_principals` functions in `load_to_olap.py` file as `load_titles` as schema mentioned in `olap/ddl/01_create_tables.sql` file.

- Generate a small benchmark file to compare Spark and ClickHouse for an aggregation query on numVotes and average on averageRating.

- Fix the grammer and presentation of README.md file and beautify it

