## Overview

Dozer is a **real time data movement tool leveraging CDC from various sources to multiple sinks.**

Dozer is magnitudes of times faster than Debezium+Kafka and natively supports stateless transformations. 
Primarily used for moving data into warehouses. In our own application, we move data to **Clickhouse** and build data APIs and integration with LLMs. 

## How to use it
Dozer runs with a single configuration file like the following:
```yaml
app_name: dozer-bench
version: 1
connections:
  - name: pg_1
    config: !Postgres
      user: user
      password: postgres
      host: localhost
      port: 5432
      database: customers
sinks:
  - name: customers
    config: !Dummy
      table_name: customers
```

Full documentation can be found [here](https://github.com/getdozer/dozer/blob/main/dozer-types/src/models/config.rs#L15)


## Supported Sources

| Connector            | Extraction | Resuming | Enterprise          |
| -------------------- | ---------- | -------- | ------------------- |
| Postgres             | ✅          | ✅        | ✅                   |
| MySQL                | ✅          | ✅        | ✅                   |
| Snowflake            | ✅          | ✅        | ✅                   |
| Kafka                | ✅          | 🚧        | ✅                   |
| MongoDB              | ✅          | 🎯        | ✅                   |
| Amazon S3            | ✅          | 🎯        | ✅                   |
| Google Cloud Storage | ✅          | 🎯        | ✅                   |
| **Oracle             | ✅          | ✅        | **Enterprise Only** |
| **Aerospike          | ✅          | ✅        | **Enterprise Only** |


## Supported Sinks
| Database   | Connectivity | Enterprise          |
| ---------- | ------------ | ------------------- |
| Clickhouse | ✅            |                     |
| Postgres   | ✅            |                     |
| MySQL      | ✅            |                     |
| Big Query  | ✅            |                     |
| Oracle     | ✅            | **Enterprise Only** |
| Aerospike  | ✅            | **Enterprise Only** |

## Community Videos

Watch the animated introduction to Dozer:

[**Dozer Intro Video**](dozer_intro_video.mp4)

**`dozer_intro_video.mp4`** (1920×1080, 53s) — animated overview of what Dozer does, its standout features, supported sources/sinks, practical use cases, live dashboard screenshots, and a compact Getting Started config-file demo.

The video is generated from `scripts/make_intro_video.py` using MoviePy. Re-run the script to regenerate it after any visual or content changes.

> **Status vs issue #1631:** Overview + demo + repo link are done. The one remaining acceptance criterion — releasing the video on a YouTube channel — is pending the operator (needs your YouTube account). Once you share the YouTube URL, it can be added to the end card and the video re-rendered.
