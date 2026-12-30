import re
import json
import os
from collections.abc import Mapping
from typing import Any

import psycopg
from psycopg import sql


TYPE_PATTERN = re.compile(
    r"^(?:VARCHAR\(\d+\)|CHAR\(\d+\)|BIGINT|INTEGER|SMALLINT|"
    r"DECIMAL\(\d+(?:,\d+)?\)|NUMERIC\(\d+(?:,\d+)?\)|"
    r"BOOLEAN|DATE|TIMESTAMP|TIMESTAMPTZ|REAL|DOUBLE PRECISION|"
    r"SUPER)$",
    re.IGNORECASE,
)


def expand_metadata_config(value: Any) -> Any:
    if isinstance(value, str):
        for key, val in os.environ.items():
            value = value.replace("${" + key + "}", val)
        return value
    if isinstance(value, list):
        return [expand_metadata_config(item) for item in value]
    if isinstance(value, dict):
        return {key: expand_metadata_config(item) for key, item in value.items()}
    return value


def normalize_metadata(
    entries: list[dict[str, Any]],
    default_schema: str = "public",
) -> list[dict[str, Any]]:
    normalized = []
    for entry in entries:
        table_name = entry.get("table_name") or entry.get("table")
        columns = entry.get("columns")
        if not table_name or not isinstance(columns, list):
            raise ValueError("Metadata entries require table_name/table and a columns array")

        normalized_columns = []
        for position, column in enumerate(columns, start=1):
            if isinstance(column, str):
                column = {"name": column, "type": "VARCHAR(256)"}
            name = column.get("name") or column.get("column_name")
            data_type = column.get("type") or column.get("data_type") or "VARCHAR(256)"
            if not name:
                raise ValueError("Every metadata column requires a name")
            if not TYPE_PATTERN.match(str(data_type).strip()):
                raise ValueError(
                    f"Unsafe or unsupported Redshift data type '{data_type}' "
                    f"for column '{name}'"
                )
            normalized_columns.append(
                {
                    "name": name,
                    "type": str(data_type).strip().upper(),
                    "nullable": bool(column.get("nullable", True)),
                    "ordinal": position,
                }
            )

        normalized.append(
            {
                "schema_name": entry.get("schema_name") or entry.get("schema") or default_schema,
                "table_name": table_name,
                "source_name": entry.get("source_name") or entry.get("source") or table_name,
                "columns": normalized_columns,
                "api_url": entry.get("api_url") or entry.get("url"),
                "data_path": entry.get("data_path"),
            }
        )
    return normalized


def _identifier(name: str) -> sql.Identifier:
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_$]*$", name):
        raise ValueError(f"Unsafe SQL identifier '{name}'")
    return sql.Identifier(name)


def ensure_metadata_tables(
    connection: psycopg.Connection,
    schema: str,
) -> tuple[sql.Identifier, sql.Identifier]:
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL(
            "CREATE TABLE IF NOT EXISTS {}.{} ("
            "schema_name VARCHAR(128) NOT NULL,"
            "table_name VARCHAR(128) NOT NULL,"
            "source_name VARCHAR(128) NOT NULL,"
            "load_type VARCHAR(32) NOT NULL,"
            "source_config VARCHAR(65535),"
            "active BOOLEAN NOT NULL DEFAULT TRUE,"
            "updated_at TIMESTAMP NOT NULL DEFAULT GETDATE(),"
            "PRIMARY KEY (schema_name, table_name)"
            ")"
        ).format(_identifier(schema), _identifier("etl_table_metadata")))

        cursor.execute(sql.SQL(
            "CREATE TABLE IF NOT EXISTS {}.{} ("
            "schema_name VARCHAR(128) NOT NULL,"
            "table_name VARCHAR(128) NOT NULL,"
            "column_name VARCHAR(128) NOT NULL,"
            "data_type VARCHAR(128) NOT NULL,"
            "ordinal_position INTEGER NOT NULL,"
            "nullable BOOLEAN NOT NULL,"
            "PRIMARY KEY (schema_name, table_name, column_name)"
            ")"
        ).format(_identifier(schema), _identifier("etl_column_metadata")))

        table_metadata = sql.SQL(".").join((_identifier(schema), _identifier("etl_table_metadata")))
        cursor.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s",
            (schema, "etl_table_metadata"),
        )
        existing_columns = {row[0].lower() for row in cursor.fetchall()}
        if "load_type" not in existing_columns:
            cursor.execute(
                sql.SQL(
                    "ALTER TABLE {} ADD COLUMN load_type VARCHAR(32) DEFAULT 'api' NOT NULL"
                ).format(table_metadata)
            )
        if "source_config" not in existing_columns:
            cursor.execute(
                sql.SQL(
                    "ALTER TABLE {} ADD COLUMN source_config VARCHAR(65535)"
                ).format(table_metadata)
            )
    connection.commit()
    return _identifier("etl_table_metadata"), _identifier("etl_column_metadata")


def ensure_table(
    connection: psycopg.Connection,
    schema: str,
    table: str,
    columns: list[dict[str, Any]],
) -> None:
    full_table = sql.SQL(".").join((_identifier(schema), _identifier(table)))
    definitions = []
    for column in columns:
        definition = sql.SQL("{} {}").format(
            _identifier(column["name"]),
            sql.SQL(column["type"]),
        )
        if not column["nullable"]:
            definition = sql.SQL("{} NOT NULL").format(definition)
        definitions.append(definition)

    with connection.cursor() as cursor:
        cursor.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                full_table,
                sql.SQL(", ").join(definitions),
            )
        )
        cursor.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s",
            (schema, table),
        )
        existing = {row[0].lower() for row in cursor.fetchall()}
        for column in columns:
            if column["name"].lower() not in existing:
                cursor.execute(
                    sql.SQL("ALTER TABLE {} ADD COLUMN {}").format(
                        full_table,
                        sql.SQL("{} {}").format(
                            _identifier(column["name"]),
                            sql.SQL(column["type"]),
                        ),
                    )
                )
    connection.commit()


def read_registry(
    connection: psycopg.Connection,
    metadata_schema: str,
    metadata_table: str = "etl_table_metadata",
    column_table: str = "etl_column_metadata",
) -> list[dict[str, Any]]:
    ensure_metadata_tables(connection, metadata_schema)
    table = sql.SQL(".").join((_identifier(metadata_schema), _identifier(metadata_table)))
    columns = sql.SQL(".").join((_identifier(metadata_schema), _identifier(column_table)))

    with connection.cursor() as cursor:
        cursor.execute(
            sql.SQL(
                "SELECT t.schema_name, t.table_name, t.source_name, t.load_type, "
                "t.source_config, c.column_name, c.data_type, c.ordinal_position, c.nullable "
                "FROM {} t "
                "LEFT JOIN {} c "
                "ON c.schema_name = t.schema_name AND c.table_name = t.table_name "
                "WHERE t.active = TRUE "
                "ORDER BY t.schema_name, t.table_name, c.ordinal_position"
            ).format(table, columns)
        )
        rows = cursor.fetchall()

    entries: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        schema_name, table_name, source_name, load_type, source_config = row[:5]
        key = (schema_name, table_name)
        if key not in entries:
            try:
                parsed_config = json.loads(source_config) if source_config else {}
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Invalid JSON source_config for {schema_name}.{table_name}"
                ) from exc
            parsed_config = expand_metadata_config(parsed_config)
            entries[key] = {
                "schema_name": schema_name,
                "table_name": table_name,
                "source_name": source_name,
                "load_type": str(load_type).lower(),
                "source_config": parsed_config,
                "columns": [],
            }
        if row[5]:
            entries[key]["columns"].append(
                {
                    "name": row[5],
                    "type": row[6],
                    "ordinal": row[7],
                    "nullable": bool(row[8]),
                }
            )

    if not entries:
        raise ValueError("No active entries found in centralized metadata")
    for entry in entries.values():
        if not entry["columns"]:
            raise ValueError(
                f"No columns defined for {entry['schema_name']}.{entry['table_name']}"
            )
        ensure_table(
            connection,
            entry["schema_name"],
            entry["table_name"],
            entry["columns"],
        )
    return list(entries.values())


def sync_metadata(
    connection: psycopg.Connection,
    schema: str,
    entries: list[dict[str, Any]],
) -> None:
    ensure_metadata_tables(connection, schema)
    table_meta = sql.SQL(".").join((_identifier(schema), _identifier("etl_table_metadata")))
    column_meta = sql.SQL(".").join((_identifier(schema), _identifier("etl_column_metadata")))

    with connection.cursor() as cursor:
        for entry in entries:
            cursor.execute(
                sql.SQL("DELETE FROM {} WHERE schema_name = %s AND table_name = %s").format(
                    table_meta
                ),
                (entry["schema_name"], entry["table_name"]),
            )
            cursor.execute(
                sql.SQL(
                    "INSERT INTO {} "
                    "(schema_name, table_name, source_name, load_type, "
                    "source_config, active, updated_at) "
                    "VALUES (%s, %s, %s, %s, %s, TRUE, GETDATE())"
                ).format(table_meta),
                (
                    entry["schema_name"],
                    entry["table_name"],
                    entry["source_name"],
                    entry.get("load_type", "api"),
                    json.dumps(entry.get("source_config") or {}),
                ),
            )

            cursor.execute(
                sql.SQL("DELETE FROM {} WHERE schema_name = %s AND table_name = %s").format(
                    column_meta
                ),
                (entry["schema_name"], entry["table_name"]),
            )
            for column in entry["columns"]:
                cursor.execute(
                    sql.SQL(
                        "INSERT INTO {} "
                        "(schema_name, table_name, column_name, data_type, "
                        "ordinal_position, nullable) VALUES (%s, %s, %s, %s, %s, %s)"
                    ).format(column_meta),
                    (
                        entry["schema_name"],
                        entry["table_name"],
                        column["name"],
                        column["type"],
                        column["ordinal"],
                        column["nullable"],
                    ),
                )
    connection.commit()
    for entry in entries:
        ensure_table(connection, entry["schema_name"], entry["table_name"], entry["columns"])
