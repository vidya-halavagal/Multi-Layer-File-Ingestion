# Multi-Layer File Ingestion

![Python](https://img.shields.io/badge/Python-3.10%2B-blue)
![PySpark](https://img.shields.io/badge/PySpark-Batch%20ETL-orange)
![MySQL](https://img.shields.io/badge/MySQL-Audit%20%26%20Storage-4479A1)

A metadata-driven batch file ingestion pipeline built with Python, PySpark and MySQL. It polls an input folder on a fixed schedule, validates each CSV file in several layers, loads valid data into a MySQL table chosen by the file's feed, and records the outcome of every file in an audit table.

## Table of contents

1. [Overview](#overview)
2. [Key features](#key-features)
3. [Feeds: how the pipeline is metadata driven](#feeds-how-the-pipeline-is-metadata-driven)
4. [Architecture](#architecture)
5. [How the pipeline works](#how-the-pipeline-works)
6. [Technology stack](#technology-stack)
7. [Project structure](#project-structure)
8. [Prerequisites](#prerequisites)
9. [Installation](#installation)
10. [Configuration](#configuration)
11. [Usage](#usage)
12. [Adding a new feed](#adding-a-new-feed)
13. [File statuses and error handling](#file-statuses-and-error-handling)
14. [Audit data model](#audit-data-model)
15. [Testing](#testing)
16. [Known limitations](#known-limitations)
17. [Security notes](#security-notes)

## Overview

The pipeline runs for one feed at a time, for example `customers` or `orders`. It runs in rounds. A new round starts at every poll interval and works within a fixed time budget. Files that do not fit in the budget are carried over to the next round. Each file passes through name, duplicate, header and data checks before it is written to MySQL. Every outcome is logged with the feed name, so each file and each loaded record can be traced.

## Key features

- **Metadata driven**: file name pattern (including the extension), delimiter, columns and target table are defined per feed in a YAML file. A new file type needs a new YAML file and a new table, not new code.
- **One feed per run**: `--feed` is required, so nothing is processed by accident.
- **Scheduled polling** with a time budget per round and a rest period between rounds.
- **Leftover queue**: files not reached in one round are processed first in the next.
- **Layered validation**: file name pattern, SHA-256 duplicate detection, header check and strict row parsing.
- **Strict parsing**: Spark reads in `FAILFAST` mode, so malformed rows are found before anything is written.
- **Change detection**: the same file name with new content is treated as a new version, not a duplicate.
- **Retry with a limit**: technical failures are retried in later rounds until `max_retries` is reached.
- **Crash recovery**: rows left in `PROCESSING` after a crash are marked `FAILED` and retried.
- **Full audit trail**: every file has an audit row with its feed name, and every record points back to it.

## Feeds: how the pipeline is metadata driven

The code is the same for every file type. A small YAML file per feed, stored in `config/feeds/`, tells the pipeline what to expect.

```yaml
# config/feeds/customers.yaml
feed_name: "customers"
file_name_pattern: '^[a-zA-Z]+_[a-zA-Z]+_\d{8}\.txt$'
delimiter: ","
target_table: "customers"
file_columns:
  id: integer
  name: string
  address: string
  amount: double
```

```yaml
# config/feeds/orders.yaml
feed_name: "orders"
file_name_pattern: '^orders_\d{8}\.csv$'
delimiter: ","
target_table: "orders"
file_columns:
  order_id: integer
  item: string
  price: double
```

| Feed setting | Used for |
|---|---|
| `feed_name` | Written to every audit row and shown in the logs |
| `file_name_pattern` | Chooses which files in the input folder belong to this feed, and validates the name |
| `delimiter` | Header check and Spark read |
| `file_columns` | Expected header, and the Spark schema (names and types) |
| `target_table` | MySQL table that receives the rows |

Two feeds are included:

| Feed | File name | Header | Target table |
|---|---|---|---|
| `customers` | two words and a date, ending in `.txt`, for example `anna_berlin_20261217.txt` | `id,name,address,amount` | `customers` |
| `orders` | `orders_` and a date, ending in `.csv`, for example `orders_20260312.csv` | `order_id,item,price` | `orders` |

Input files are CSV data: one header line, then one row per line, with the columns separated by the feed's `delimiter` (a comma by default). The file extension is part of `file_name_pattern`, so each feed can use its own: the customers pattern ends in `.txt` and the orders pattern ends in `.csv`.

Settings shared by all feeds (folders, polling, retry, database) stay in `config/ingestion_config.yaml`.

## Architecture

The code is split into small layers. Each layer has one responsibility, and `orchestration` is the only layer that connects the others.

| Layer | Responsibility |
|---|---|
| `config` | Reads the main YAML file and the feed YAML files, builds database settings, sets up logging |
| `scheduling` | Poll scheduler and time budget |
| `discovery` | Lists input files and builds the processing queue |
| `validation` | File name, header, hash and duplicate checks |
| `processing` | Spark session and file reader |
| `database` | MySQL connection, SQL queries and the table writer |
| `audit` | Status values and audit table access |
| `file_management` | Moves files between folders |
| `recovery` | Marks stuck files as failed |
| `orchestration` | Processes one file and runs one round |

The entry point is `bin/run_ingestion.py`.

### How the layers and folders connect

```mermaid
flowchart TD
    CLI["bin/run_ingestion.py<br/>--feed name"] --> CFG["config<br/>ingestion_config.yaml, feeds/name.yaml, .env"]
    CLI --> SCH["scheduling<br/>poll scheduler, time budget"]
    SCH --> RR["orchestration: round_runner"]
    IN[("data/raw_files")] --> DISC
    RR --> REC["recovery<br/>stuck files to FAILED"]
    RR --> DISC["discovery<br/>scanner and queue"]
    RR --> FP["orchestration: file_processor"]
    FP --> VAL["validation<br/>name, hash, duplicate, header"]
    FP --> PRO["processing<br/>Spark session and reader"]
    FP --> DBW["database<br/>table writer"]
    FP --> AUD["audit<br/>audit repository"]
    FP --> FM["file_management<br/>file mover"]
    REC --> LOG[("ingested_files")]
    AUD --> LOG
    DBW --> DATA[("customers / orders")]
    FM --> PROC[("data/processed")]
    FM --> REJ[("data/rejected")]
```

## How the pipeline works

### Start

1. `bin/run_ingestion.py --feed customers` reads the feed name. If `--feed` is missing, the program stops with an error before anything starts.
2. It loads `.env`, `config/ingestion_config.yaml` and `config/feeds/customers.yaml`. A feed name without a YAML file stops the program with a clear error.
3. It sets up logging, database settings, the audit repository, Spark and the poll scheduler, once.
4. A loop runs one round per poll interval until `Ctrl+C`.

### One round

1. Rows stuck in `PROCESSING` longer than `stuck_timeout_minutes` are marked `FAILED`, so they can be retried.
2. The queue is built: leftover files from the last round first, then new files from the input folder.
3. The queue is filtered by the feed's file name pattern. Files of other feeds are skipped and stay in the input folder.
4. Before each file, the time budget is checked. If it is used up, the remaining files wait for the next round.
5. Each file is processed (see below). One failing file never stops the round.
6. The scheduler rests until the next interval starts.

### One file

1. Compute the SHA-256 hash.
2. Check the file name against the feed pattern. Bad name: reject.
3. Look up name and hash in the audit table. Already `LOADED`: reject as duplicate. Same name with a new hash: a new version.
4. Retry limit reached: reject.
5. Insert an audit row with status `PROCESSING` and the feed name.
6. Check the header against the feed columns and delimiter. Wrong header: reject.
7. Read the file with Spark in `FAILFAST` mode using the feed schema. Malformed rows: reject.
8. Write the rows to the feed's target table, with the `audit_id` on every row.
9. Mark the audit row `LOADED` and move the file to `processed`.
10. A technical error at any step marks the row `FAILED`. The file stays in the input folder and is retried in the next round.

```mermaid
flowchart TD
    S[Start with --feed name] --> S2[Load config and feed YAML]
    S2 --> A[Round starts]
    A --> B[Mark stuck PROCESSING rows as FAILED]
    B --> C[Build queue: leftover files first, then new files]
    C --> C2[Keep only files matching the feed pattern]
    C2 --> D{Time left?}
    D -- No --> Z[Keep remaining files for the next round]
    D -- Yes --> E[Compute SHA-256 hash]
    E --> F{Valid file name?}
    F -- No --> R[Reject and log]
    F -- Yes --> G{Already loaded?}
    G -- Yes --> R
    G -- No --> H{Retry limit reached?}
    H -- Yes --> R
    H -- No --> I[Insert audit row: PROCESSING]
    I --> J{Valid header?}
    J -- No --> R
    J -- Yes --> K[Read with Spark FAILFAST]
    K -- Malformed rows --> R
    K -- OK --> L[Write to the feed target table]
    L -- Technical error --> X[Mark FAILED, retry next round]
    L -- OK --> M[Mark LOADED, move to processed]
    M --> D
    R --> D
    X --> D
```

The time budget is checked only between files. A file that has started always finishes, so a very large file can make a round run longer than the budget.

## Technology stack

| Component | Technology |
|---|---|
| Language | Python 3 |
| Processing | PySpark |
| Database | MySQL (audit table and one data table per feed) |
| Configuration | YAML (`PyYAML`) and `.env` (`python-dotenv`) |
| Command line | `argparse` |
| Database access | `mysql-connector-python` for audit queries, Spark JDBC for bulk writes |

## Project structure

```
Multi-Layer-File-Ingestion/
├── bin/
│   ├── run_ingestion.py            Entry point: starts one feed and keeps it running
│   └── check_db_connection.py      Verifies the MySQL login and connection
├── config/
│   ├── ingestion_config.yaml       Shared settings: paths, timing, retry, tables, database
│   └── feeds/
│       ├── customers.yaml          Rules for customer files
│       └── orders.yaml             Rules for order files
├── src/
│   ├── config/                     YAML and feed reader, database settings, logging
│   ├── scheduling/                 Poll scheduler, time budget
│   ├── discovery/                  File scanner, file queue
│   ├── validation/                 Name, header, hash and duplicate validators
│   ├── processing/                 Spark session, file reader
│   ├── database/                   Connection, queries, table writer
│   ├── audit/                      Ingestion status, audit repository
│   ├── file_management/            File mover
│   ├── recovery/                   Stuck file recovery
│   └── orchestration/              File processor, round runner
├── sql/
│   ├── schema/                     Table creation scripts (final shape of each table)
│   └── migrations/                 Numbered changes for a database that already exists
├── notebooks/                      One notebook per layer, used for testing
├── data/
│   ├── raw_files/                  Input folder
│   ├── processed/                  Successfully loaded files
│   └── rejected/                   Rejected files
├── logs/                           pipeline.log (not tracked in Git)
├── .env.example                    Template for the .env file
├── requirements.txt
└── README.md
```

The folders under `data/` are tracked with an empty `.gitkeep` file. Their contents are ignored by Git.

## Prerequisites

- Python 3.10 or newer
- Java runtime (required by Spark)
- MySQL server
- Python packages listed in `requirements.txt`

## Installation

1. Install the dependencies:

   ```
   pip install -r requirements.txt
   ```

2. Create the database tables by running the scripts in `sql/schema/` in this order. The audit table comes first, because the data tables point to it:

   ```
   ingested_files.sql
   customers.sql
   orders.sql
   ```

   A database that already exists from an earlier version is upgraded with the scripts in `sql/migrations/`, run once each in numeric order. A new database needs only the schema scripts.

3. Create a `.env` file in the project root, based on `.env.example`:

   ```
   MYSQL_USER=your_mysql_user
   MYSQL_PASSWORD=your_mysql_password
   ```

4. Review `config/ingestion_config.yaml` and the feed files in `config/feeds/` (see [Configuration](#configuration)).

5. Verify the database connection:

   ```
   python bin\check_db_connection.py
   ```

## Configuration

Shared settings are in `config/ingestion_config.yaml`. Rules for each file type are in `config/feeds/<feed>.yaml`. Only the MySQL credentials are kept in `.env`.

| Section of `ingestion_config.yaml` | Contents |
|---|---|
| `paths` | Input, processed and rejected folders |
| `polling` | `interval_minutes`, `execution_budget_minutes`, `stuck_timeout_minutes` |
| `retry` | `max_retries`: how many times a failed file is retried |
| `tables` | Audit table name |
| `database` | MySQL host, port, database name and JDBC driver |

| Key in a feed file | Contents |
|---|---|
| `feed_name` | Short name of the feed, used in the audit table and the logs |
| `file_name_pattern` | Regular expression the whole file name must match |
| `delimiter` | Character that separates the columns |
| `target_table` | MySQL table that receives the rows |
| `file_columns` | Column names and types in file order (`integer`, `string`, `double`) |

**Polling rules**

- `execution_budget_minutes` must be smaller than `interval_minutes`. The difference is the rest time between rounds.
- `stuck_timeout_minutes` only cleans up rows left behind by a crash or a killed process. It does not limit how long a file may take.

**Feed rules**

- A file name must match the pattern of one feed only. Start each pattern with the feed name, or make sure patterns cannot overlap.
- The columns in `file_columns`, the header of the files and the columns of the target table must match.

## Usage

Run from the project root. The feed name is required:

```
python bin\run_ingestion.py --feed customers
python bin\run_ingestion.py --feed orders
```

| Command | Result |
|---|---|
| `--feed customers` | Processes only files that match the customers pattern |
| `--feed orders` | Processes only files that match the orders pattern |
| no `--feed` | Stops with an error, nothing is processed |
| `--feed` with an unknown name | Stops with `Feed config not found` |

Place files in `data/raw_files`. Files of other feeds are left where they are until their own run. Progress is written to the console and to `logs/pipeline.log`. Stop the pipeline with `Ctrl+C`; Spark is shut down before the process exits.

Each feed is a separate process. To ingest several feeds, start one run per feed, or schedule one job per feed.

## Adding a new feed

1. Create `config/feeds/<feed>.yaml` with the five keys shown above. Use a file name pattern that no other feed matches, and end it with the extension your files use (`\.csv` or `\.txt`).
2. Create `sql/schema/<table>.sql` for the target table. Copy an existing data table script and change the business columns, the checks and the constraint names. Keep `record_id`, `audit_id`, `loaded_at` and the foreign key to `ingested_files`.
3. Run the new script in MySQL.
4. Start the feed:

   ```
   python bin\run_ingestion.py --feed <feed>
   ```

No Python code changes are needed, as long as the column types are supported (`integer`, `string`, `double`). A new type needs one more entry in `TYPE_MAP` in `src/config/config_reader.py`.

## File statuses and error handling

| Status | Meaning | File location |
|---|---|---|
| `LOADED` | Loaded into MySQL | `data/processed` |
| `REJECTED` | Invalid file: bad name, duplicate, bad header, malformed rows, or too many failures | `data/rejected` |
| `FAILED` | Technical error, for example a MySQL constraint violation | `data/raw_files`, retried in the next round |

Additional behavior:

- **Duplicate**: same file name and same hash with status `LOADED`.
- **New version**: same file name with a different hash is processed as a new version.
- **Retry limit**: a file is attempted once plus `max_retries` retries. After that it is rejected with the reason "Too many failures".
- **Other feeds**: files that do not match the feed of the current run are skipped, not rejected.
- **Round isolation**: an unexpected error in one round is logged and the pipeline continues with the next round.
- **Short error reasons**: Spark and Java stack traces are reduced to one line in the audit table. The full trace is available at `DEBUG` log level.

## Audit data model

| Table | Purpose |
|---|---|
| `ingested_files` | One row per file attempt: name, hash, feed name, version, status, reason, retry count, timestamps |
| `customers` | Loaded customer rows, each linked to its audit row by `audit_id` |
| `orders` | Loaded order rows, each linked to its audit row by `audit_id` |

The `audit_id` column of each data table is a foreign key to `ingested_files` with `ON DELETE RESTRICT`. When cleaning test data, delete from the data tables first, then from `ingested_files`.

Latest result per file:

```sql
SELECT file_name, feed_name, status, retry_count, reason
FROM ingested_files
ORDER BY audit_id DESC;
```

## Testing

Each layer has a notebook in `notebooks/` with short tests that print their results. Run the cells from top to bottom. Notebooks that need a feed load the `customers` feed with `load_feed_config`.

`08_end_to_end_test.ipynb` runs the full pipeline against real Spark and MySQL. It creates sample files (valid, bad name, bad header, failing rows), runs several rounds, then re-sends valid files to test duplicate detection.

For a quick test, use a short interval in the configuration, for example `interval_minutes: 1` and `execution_budget_minutes: 0.5`, and restore the normal values afterwards.

## Known limitations

- A file that matches no feed stays in the input folder. It is not rejected and not moved, because a run for one feed cannot tell whether the file belongs to another feed.

## Security notes

- Never commit `.env`. It is listed in `.gitignore`, together with `.env.*` copies. Only `.env.example` is tracked.
- `.env.example` must contain placeholder values only.
- Use a dedicated MySQL user with the minimum required privileges.
