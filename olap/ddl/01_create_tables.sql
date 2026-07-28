-- Auto-executed by the clickhouse-server image on first container boot (mounted at /docker-entrypoint-initdb.d). 
-- Re-run manually with `docker exec -it clickhouse clickhouse-client --multiquery < 01_create_tables.sql`
-- if you need to recreate tables after the volume already exists.

CREATE DATABASE IF NOT EXISTS imdb;

CREATE TABLE IF NOT EXISTS imdb.titles
(
    tconst          String,
    titleType       LowCardinality(String),
    primaryTitle    String,
    originalTitle   String,
    isAdult         UInt8,
    startYear       UInt16,
    endYear         Nullable(UInt16),
    runtimeMinutes  Nullable(UInt16),
    genres          Array(String),
    averageRating   Nullable(Float32),
    numVotes        Nullable(UInt32),
    decade          UInt16
)
ENGINE = MergeTree
PARTITION BY (titleType, decade)
ORDER BY (titleType, decade, tconst)
PRIMARY KEY (titleType, decade, tconst);

CREATE TABLE IF NOT EXISTS imdb.name_basics
(
    nconst            String,
    primaryName       String,
    birthYear         Nullable(UInt16),
    deathYear         Nullable(UInt16),
    primaryProfession Array(String),
    knownForTitles    Array(String)
)
ENGINE = MergeTree
ORDER BY nconst;

CREATE TABLE IF NOT EXISTS imdb.title_akas
(
    titleId         String,
    ordering        UInt32,
    title           String,
    region          Nullable(String),
    language        Nullable(String),
    types           Array(String),
    attributes      Array(String),
    isOriginalTitle UInt8
)
ENGINE = MergeTree
ORDER BY (titleId, ordering);

CREATE TABLE IF NOT EXISTS imdb.title_principals
(
    tconst     String,
    ordering   UInt32,
    nconst     String,
    category   String,
    job        Nullable(String),
    characters Nullable(String)
)
ENGINE = MergeTree
ORDER BY (tconst, ordering);

