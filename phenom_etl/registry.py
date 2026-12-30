import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
SAFE_REDSHIFT_TYPE = re.compile(
    r"^(?:VARCHAR\(\d+\)|CHAR\(\d+\)|BIGINT|INTEGER|SMALLINT|"
    r"DECIMAL\(\d+(?:,\d+)?\)|NUMERIC\(\d+(?:,\d+)?\)|"
    r"BOOLEAN|DATE|TIMESTAMP|TIMESTAMPTZ|REAL|DOUBLE PRECISION|SUPER)$",
    re.IGNORECASE,
)

SOURCE_SUBTYPES = {
    "file": {"csv", "json", "xml", "txt", "dat"},
    "database": {"sqlserver", "oracle", "snowflake", "teradata", "informatica"},
    "streaming": {"kafka", "pubsub", "flink", "aws_msk", "kinesis", "pulsar", "confluent"},
}


class MetadataError(ValueError):
    pass


def identifier(value: str, field: str = "identifier") -> str:
    if not isinstance(value, str) or not SAFE_IDENTIFIER.fullmatch(value):
        raise MetadataError(f"Invalid {field}: {value}")
    return value


def normalize_columns(columns: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not isinstance(columns, list) or not columns:
        raise MetadataError("Columns must be a non-empty list")

    normalized = []
    names = set()
    for position, column in enumerate(columns, start=1):
        if not isinstance(column, dict):
            raise MetadataError("Each column must be an object")
        name = identifier(column.get("name", ""), "column name")
        data_type = str(column.get("type", "")).strip().upper()
        if name in names:
            raise MetadataError(f"Duplicate column name: {name}")
        if not SAFE_REDSHIFT_TYPE.fullmatch(data_type):
            raise MetadataError(f"Unsupported Redshift data type: {data_type}")
        names.add(name)
        normalized.append(
            {
                "name": name,
                "type": data_type,
                "nullable": bool(column.get("nullable", True)),
                "ordinal": position,
            }
        )
    return normalized


class MetadataRegistry:
    def __init__(
        self,
        table_path: str | Path = "data/metadata/etl_table_metadata.json",
        column_path: str | Path = "data/metadata/etl_column_metadata.json",
    ):
        self.table_path = Path(table_path)
        self.column_path = Path(column_path)
        self.table_path.parent.mkdir(parents=True, exist_ok=True)

    def _read(self, path: Path) -> list[dict[str, Any]]:
        if not path.exists():
            return []
        with path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
        if not isinstance(data, list):
            raise MetadataError(f"Metadata file must contain a JSON array: {path}")
        return data

    def _write(self, path: Path, data: list[dict[str, Any]]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            json.dump(data, handle, indent=2, default=str)
            handle.write("\n")

    def list_tables(self) -> list[dict[str, Any]]:
        return [entry for entry in self._read(self.table_path) if entry.get("active", True)]

    def list_all_tables(self) -> list[dict[str, Any]]:
        return self._read(self.table_path)

    def get_table(self, table_name: str) -> dict[str, Any] | None:
        identifier(table_name, "table name")
        return next(
            (
                entry
                for entry in self._read(self.table_path)
                if entry["table_name"] == table_name and entry.get("active", True)
            ),
            None,
        )

    def get_any_table(self, table_name: str) -> dict[str, Any] | None:
        identifier(table_name, "table name")
        return next(
            (
                entry
                for entry in self._read(self.table_path)
                if entry["table_name"] == table_name
            ),
            None,
        )

    def approve_table(self, table_name: str, approver: str) -> dict[str, Any]:
        identifier(table_name, "table name")
        if not approver or not approver.strip():
            raise MetadataError("Approver name is required")
        tables = self._read(self.table_path)
        found = False
        for entry in tables:
            if entry["table_name"] == table_name:
                if entry.get("validation_status") != "validated":
                    raise MetadataError(
                        "Only metadata that passed validation can be approved"
                    )
                entry["status"] = "approved"
                entry["active"] = True
                entry["approved_by"] = approver.strip()
                entry["approved_at"] = datetime.now(timezone.utc).isoformat()
                found = True
                break
        if not found:
            raise MetadataError(f"Table '{table_name}' is not registered")
        self._write(self.table_path, tables)
        return next(entry for entry in tables if entry["table_name"] == table_name)

    def reject_table(self, table_name: str, approver: str, reason: str = "") -> dict[str, Any]:
        identifier(table_name, "table name")
        if not approver or not approver.strip():
            raise MetadataError("Approver name is required")
        tables = self._read(self.table_path)
        found = False
        for entry in tables:
            if entry["table_name"] == table_name:
                entry["status"] = "rejected"
                entry["active"] = False
                entry["approved_by"] = approver.strip()
                entry["rejection_reason"] = reason.strip()
                found = True
                break
        if not found:
            raise MetadataError(f"Table '{table_name}' is not registered")
        self._write(self.table_path, tables)
        return next(entry for entry in tables if entry["table_name"] == table_name)

    def validate_source_config(
        self,
        load_type: str,
        source_config: dict[str, Any],
    ) -> list[str]:
        errors = []
        load_type = load_type.lower()
        if load_type == "file":
            path = str(source_config.get("path", "")).strip()
            if not path:
                errors.append("File source requires 'path'")
            elif not Path(path).exists():
                errors.append(f"File source path not found: {path}")
        elif load_type == "sqlserver":
            for key in ("host", "database", "query"):
                if not str(source_config.get(key, "")).strip():
                    errors.append(f"SQL Server source requires '{key}'")
        elif load_type == "database":
            for key in ("host", "database", "query"):
                if not str(source_config.get(key, "")).strip():
                    errors.append(f"Database source requires '{key}'")
            unresolved = [
                key
                for key, value in source_config.items()
                if isinstance(value, str) and "${" in value
            ]
            if unresolved:
                errors.append(
                    "Unresolved environment placeholders in: " + ", ".join(unresolved)
                )
        elif load_type == "streaming":
            transport = str(source_config.get("transport", "")).lower()
            if transport in ("kafka", "msk", "confluent"):
                for key in ("bootstrap_servers", "topic"):
                    if not str(source_config.get(key, "")).strip():
                        errors.append(f"Kafka/MSK source requires '{key}'")
            elif transport == "http":
                if not str(source_config.get("url", "")).strip():
                    errors.append("HTTP streaming source requires 'url'")
            elif transport == "pubsub":
                for key in ("project_id", "subscription"):
                    if not str(source_config.get(key, "")).strip():
                        errors.append(f"Pub/Sub source requires '{key}'")
            elif transport == "kinesis":
                for key in ("region", "stream_name"):
                    if not str(source_config.get(key, "")).strip():
                        errors.append(f"Kinesis source requires '{key}'")
            elif transport == "pulsar":
                for key in ("service_url", "topic"):
                    if not str(source_config.get(key, "")).strip():
                        errors.append(f"Pulsar source requires '{key}'")
            else:
                errors.append(
                    "Streaming source requires a supported transport "
                    "(kafka, pubsub, http, kinesis, or pulsar)"
                )
        return errors

    def get_columns(self, table_name: str) -> list[dict[str, Any]]:
        identifier(table_name, "table name")
        columns = [
            entry
            for entry in self._read(self.column_path)
            if entry["table_name"] == table_name
        ]
        return sorted(columns, key=lambda item: item["ordinal_position"])

    def register(
        self,
        *,
        schema_name: str,
        table_name: str,
        source_name: str,
        load_type: str,
        source_config: dict[str, Any],
        columns: list[dict[str, Any]],
        primary_keys: list[str],
        source_category: str = "",
        source_subtype: str = "",
    ) -> dict[str, Any]:
        identifier(schema_name, "schema name")
        identifier(table_name, "table name")
        identifier(source_name, "source name")
        load_type = load_type.lower()
        if load_type not in ("file", "sqlserver", "database", "streaming"):
            raise MetadataError("load_type must be file, sqlserver, database, or streaming")
        if not isinstance(source_config, dict):
            raise MetadataError("source_config must be a JSON object")

        display_category = source_category.lower()
        source_category = source_category.lower()
        source_subtype = source_subtype.lower().replace("-", "_").replace(" ", "_")

        if not source_category:
            if load_type == "file":
                source_category = "file"
                display_category = "file"
                source_subtype = source_subtype or "csv"
            elif load_type == "sqlserver":
                source_category = "sqlserver"
                display_category = "sqlserver"
                source_subtype = "sqlserver"
            elif load_type == "database":
                source_category = "database"
                display_category = "database"
                source_subtype = source_subtype or "oracle"
            else:
                source_category = "streaming"
                display_category = "streaming"
                source_subtype = source_subtype or "kafka"

        if source_category == "file":
            source_subtype = source_subtype or "csv"
            load_type = "file"
        elif source_category == "sqlserver":
            source_subtype = "sqlserver"
            source_category = "database"
            display_category = "sqlserver"
            load_type = "sqlserver"
        elif source_category == "database":
            source_subtype = source_subtype or "oracle"
            load_type = "sqlserver" if source_subtype == "sqlserver" else "database"
        elif source_category == "streaming":
            source_subtype = source_subtype or "kafka"
            load_type = "streaming"
        else:
            raise MetadataError("Unsupported data source category")

        if source_category == "file":
            if source_subtype not in SOURCE_SUBTYPES["file"]:
                raise MetadataError(f"Unsupported file format: {source_subtype}")
            source_config["format"] = source_subtype
        elif source_category == "database":
            allowed = SOURCE_SUBTYPES["database"]
            if source_subtype not in allowed:
                raise MetadataError(f"Unsupported database source: {source_subtype}")
            source_config["subtype"] = source_subtype
        elif source_category == "streaming":
            if source_subtype not in SOURCE_SUBTYPES["streaming"]:
                raise MetadataError(f"Unsupported streaming source: {source_subtype}")

        normalized = normalize_columns(columns)
        column_names = {column["name"] for column in normalized}
        normalized_primary_keys = []
        for name in primary_keys:
            identifier(name, "primary key column")
            if name not in column_names:
                raise MetadataError(f"Primary key column '{name}' is not in columns")
            normalized_primary_keys.append(name)
        if not normalized_primary_keys:
            raise MetadataError("At least one primary key is required")

        validation_errors = self.validate_source_config(load_type, source_config)

        table_entry = {
            "schema_name": schema_name,
            "table_name": table_name,
            "source_name": source_name,
            "load_type": load_type,
            "source_category": display_category,
            "source_subtype": source_subtype,
            "source_config": source_config,
            "primary_keys": normalized_primary_keys,
            "status": "pending",
            "validation_status": "validated" if not validation_errors else "failed",
            "validation_errors": validation_errors,
            "active": False,
        }
        tables = self._read(self.table_path)
        tables = [
            entry
            for entry in tables
            if not (
                entry.get("schema_name") == schema_name
                and entry.get("table_name") == table_name
            )
        ]
        tables.append(table_entry)
        self._write(self.table_path, tables)

        column_entries = [
            entry
            for entry in self._read(self.column_path)
            if not (
                entry.get("schema_name") == schema_name
                and entry.get("table_name") == table_name
            )
        ]
        for column in normalized:
            column_entries.append(
                {
                    "schema_name": schema_name,
                    "table_name": table_name,
                    "column_name": column["name"],
                    "data_type": column["type"],
                    "ordinal_position": column["ordinal"],
                    "nullable": column["nullable"],
                }
            )
        self._write(self.column_path, column_entries)
        return table_entry
