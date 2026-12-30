# phenom
# phenom

Python ETL that loads CSV, SQL Server, and HTTP API records into Amazon Redshift.

## Features

- JSON-configured jobs
- Streaming CSV and SQL Server rows
- API JSON extraction
- Batched Redshift inserts
- Optional truncate-before-load
- Environment-variable expansion
- Dry-run mode

## Install

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
cp .env.example .env
```

Install Microsoft ODBC Driver 18 before using SQL Server.

## Configure

Copy `jobs.example.json` and edit source and target sections. Credentials can use
`${ENV_VAR}` placeholders. Create the example tables with:

```bash
psql "$REDSHIFT_CONNECTION_STRING" -f sql/create_tables.sql
```

Export the variables from `.env.example` before running.

## Run

```bash
python -m phenom_etl.cli jobs.example.json
python -m phenom_etl.cli jobs.example.json --job customers_csv
python -m phenom_etl.cli jobs.example.json --dry-run
python -m phenom_etl.cli jobs.example.json --verbose
```

## Job configuration

Each job has `source` and `target`. Source types are:

- `csv`: `path`, optional `delimiter` and `encoding`
- `sqlserver`: `host`, `database`, `query`, optional `port`, `user`, `password`,
  `parameters`, `fetch_size`, `driver`, `encrypt`, and `trust_server_certificate`
- `api`: `url`, optional `data_path`, `headers`, `token`, `params`, and
  `timeout_seconds`

The target requires `host`, `database`, `user`, `password`, `schema`, `table`,
and `columns`. `truncate` defaults to false; `batch_size` defaults to 500.

## Metadata-driven API ingestion

An API job can expose table and column metadata from `metadata_url`. The metadata
response is an array such as:

```json
[
  {
    "schema_name": "public",
    "table_name": "customers",
    "source_name": "crm_api",
    "api_url": "https://api.example.com/v1/customers",
    "data_path": "data",
    "columns": [
      {"name": "customer_id", "type": "BIGINT", "nullable": false},
      {"name": "name", "type": "VARCHAR(256)", "nullable": true},
      {"name": "email", "type": "VARCHAR(256)", "nullable": true}
    ]
  }
]
```

For this mode, the target requires Redshift connection settings plus
`metadata_schema` (default `public`). Before data is loaded, the loader:

1. Creates `etl_table_metadata` and `etl_column_metadata` if missing.
2. Synchronizes table and column definitions from the API metadata.
3. Creates each business table if missing.
4. Adds missing columns to existing business tables.
5. Loads matching API records using the metadata column names.

## Centralized Redshift metadata registry

The preferred metadata-driven mode reads active entries directly from
`public.etl_table_metadata` and joins them with
`public.etl_column_metadata`.

Run it with:

```bash
python -m phenom_etl.cli jobs.example.json --job centralized_registry
python -m phenom_etl.cli jobs.example.json --job centralized_registry --dry-run
```

The table registry must contain:

- `schema_name`: target Redshift schema
- `table_name`: target business table
- `source_name`: descriptive source identifier
- `load_type`: `file`, `sqlserver`, `streaming`, or `api`
- `source_config`: JSON settings for that source
- `active`: only `TRUE` entries are processed

The column registry contains `column_name`, `data_type`,
`ordinal_position`, and `nullable` for every target table. The loader creates
missing tables and adds missing columns according to these two registry tables.

Example `source_config` values:

```json
{"path":"./data/<business-table>/*.csv","truncate":false,"batch_size":500}
{"host":"sql.example","database":"source","query":"SELECT * FROM dbo.source_table","truncate":false}
{"url":"https://api.example.com/v1/<business-table>","token":"${API_TOKEN}","data_path":"data"}
{"transport":"http","url":"https://stream.example.com/events","truncate":false}

## Metadata registration and file-loading UI

The UI maintains a centralized JSON metadata registry with:

- Schema and target table names
- Source name and load type
- File, SQL Server, or streaming source configuration
- Column names, Redshift types, nullability, and ordinal position
- One or more primary key columns

The loader validates source rows and writes the result to a JSON Lines file.
Redshift is not required in this file-only mode.

```bash
python -m pip install -e ".[dev]"
export REDSHIFT_HOST=...
export REDSHIFT_DATABASE=analytics
export REDSHIFT_USER=etl_user
export REDSHIFT_PASSWORD=...
phenom-ui
```

Open `http://localhost:8001/`.

Registry API:

```text
GET /api/registry
POST /register
POST /load
```