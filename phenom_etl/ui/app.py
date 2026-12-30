import json
import os
import re
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from phenom_etl.registry import MetadataError, MetadataRegistry
from phenom_etl.sources import read_source


BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent.parent
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))
app = FastAPI(title="Metadata-driven Data Loader")

registry = MetadataRegistry(
    table_path=os.getenv(
        "METADATA_TABLE_FILE",
        str(PROJECT_ROOT / "data" / "metadata" / "etl_table_metadata.json"),
    ),
    column_path=os.getenv(
        "METADATA_COLUMN_FILE",
        str(PROJECT_ROOT / "data" / "metadata" / "etl_column_metadata.json"),
    ),
)


def parse_json_object(text: str, field_name: str) -> dict[str, Any]:
    try:
        value = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{field_name} must be valid JSON") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{field_name} must be a JSON object")
    return value


def parse_columns(text: str) -> list[dict[str, Any]]:
    try:
        value = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError("Columns must be valid JSON") from exc
    if not isinstance(value, list) or not value:
        raise ValueError("Columns must be a non-empty JSON array")
    return value


def validate_record(record: dict[str, Any], columns: list[dict[str, Any]]) -> list[str]:
    errors = []
    allowed = {column["column_name"] for column in columns}
    for unknown in sorted(set(record) - allowed):
        errors.append(f"Unknown column: {unknown}")

    for column in columns:
        name = column["column_name"]
        data_type = column["data_type"].upper()
        value = record.get(name)
        if value is None:
            if not column["nullable"]:
                errors.append(f"{name} is required")
            continue

        if data_type in ("BIGINT", "INTEGER", "SMALLINT"):
            if isinstance(value, bool):
                errors.append(f"{name} must be an integer")
            else:
                try:
                    int(value)
                except (TypeError, ValueError):
                    errors.append(f"{name} must be an integer")
        elif data_type.startswith(("DECIMAL", "NUMERIC", "REAL", "DOUBLE")):
            try:
                float(value)
            except (TypeError, ValueError):
                errors.append(f"{name} must be numeric")
        elif data_type.startswith(("VARCHAR", "CHAR")):
            match = re.fullmatch(r"(?:VARCHAR|CHAR)\((\d+)\)", data_type)
            if match and isinstance(value, str) and len(value) > int(match.group(1)):
                errors.append(f"{name} exceeds the configured length")
        elif data_type == "BOOLEAN":
            if not isinstance(value, bool) and str(value).lower() not in ("true", "false", "1", "0"):
                errors.append(f"{name} must be true or false")
    return errors


def normalize_record(record: dict[str, Any], columns: list[dict[str, Any]]) -> dict[str, Any]:
    result = {}
    for column in columns:
        name = column["column_name"]
        data_type = column["data_type"].upper()
        value = record.get(name)
        if value is None:
            result[name] = None
        elif data_type in ("BIGINT", "INTEGER", "SMALLINT"):
            result[name] = int(value)
        elif data_type.startswith(("DECIMAL", "NUMERIC", "REAL", "DOUBLE")):
            result[name] = float(value)
        elif data_type == "BOOLEAN":
            result[name] = str(value).lower() in ("true", "1", "yes", "on")
        else:
            result[name] = value
    return result


def output_path(table_name: str) -> Path:
    configured = os.getenv("UI_OUTPUT_FILE")
    if configured:
        path = Path(configured)
        return path if path.is_absolute() else PROJECT_ROOT / path
    return PROJECT_ROOT / "data" / "output" / f"{table_name}.jsonl"


def expand_environment(value: Any) -> Any:
    if isinstance(value, str):
        expanded = value
        for key, env_value in os.environ.items():
            expanded = expanded.replace("${" + key + "}", env_value)
        return expanded
    if isinstance(value, list):
        return [expand_environment(item) for item in value]
    if isinstance(value, dict):
        return {key: expand_environment(item) for key, item in value.items()}
    return value


def load_to_file(
    entry: dict[str, Any],
    columns: list[dict[str, Any]],
    mode: str = "append",
) -> dict[str, Any]:
    source = expand_environment(dict(entry["source_config"]))
    if entry["load_type"] == "file" and source.get("path"):
        source_path = Path(str(source["path"]))
        if not source_path.is_absolute():
            source["path"] = str(PROJECT_ROOT / source_path)
    source["type"] = "database" if entry["load_type"] == "database" else entry["load_type"]
    source["subtype"] = entry.get("source_subtype", "")

    valid_records = []
    invalid_records = []
    for record in read_source(source):
        normalized = normalize_record(record, columns)
        errors = validate_record(normalized, columns)
        if errors:
            invalid_records.append({"record": record, "errors": errors})
        else:
            valid_records.append(normalized)

    path = output_path(entry["table_name"])
    path.parent.mkdir(parents=True, exist_ok=True)

    existing = []
    if mode == "append" and path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if line:
                existing.append(json.loads(line))

    records = existing + valid_records if mode == "append" else valid_records
    primary_keys = entry["primary_keys"]
    if mode == "upsert" and primary_keys:
        indexed = {}
        for record in existing:
            key = tuple(record.get(name) for name in primary_keys)
            indexed[key] = record
        for record in valid_records:
            key = tuple(record.get(name) for name in primary_keys)
            indexed[key] = record
        records = list(indexed.values())

    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(
                json.dumps(
                    {
                        "schema": entry["schema_name"],
                        "table": entry["table_name"],
                        **record,
                    },
                    default=str,
                )
                + "\n"
            )

    return {
        "valid": len(valid_records),
        "invalid": len(invalid_records),
        "written": len(records),
        "path": str(path),
        "invalid_records": invalid_records,
    }


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    tables = registry.list_all_tables()
    return templates.TemplateResponse(
        request,
        "registry.html",
        {
            "request": request,
            "tables": tables,
            "approved_tables": registry.list_tables(),
            "message": None,
            "errors": [],
        },
    )


@app.post("/register", response_class=HTMLResponse)
async def register(
    request: Request,
    schema_name: str = Form("public"),
    table_name: str = Form(...),
    source_name: str = Form(...),
    load_type: str = Form(...),
    source_config: str = Form(...),
    columns: str = Form(...),
    primary_keys: str = Form(...),
    source_category: str = Form("file"),
    source_subtype: str = Form("csv"),
):
    try:
        config = parse_json_object(source_config, "Source configuration")
        column_definitions = parse_columns(columns)
        pk_names = [
            item.strip()
            for item in primary_keys.split(",")
            if item.strip()
        ]
        entry = registry.register(
            schema_name=schema_name.strip(),
            table_name=table_name.strip(),
            source_name=source_name.strip(),
            load_type=load_type,
            source_config=config,
            columns=column_definitions,
            primary_keys=pk_names,
            source_category=source_category,
            source_subtype=source_subtype,
        )
        message = (
            f"Registered {entry['schema_name']}.{entry['table_name']} "
            f"using {entry['load_type']} source. "
            + (
                "It is pending approval."
                if entry["validation_status"] == "validated"
                else "Validation failed; approval is not available."
            )
        )
        return templates.TemplateResponse(
            request,
            "registry.html",
            {
                "request": request,
                "tables": registry.list_all_tables(),
                "approved_tables": registry.list_tables(),
                "message": message,
                "errors": [],
            },
        )
    except (MetadataError, ValueError) as exc:
        return templates.TemplateResponse(
            request,
            "registry.html",
            {
                "request": request,
                "tables": registry.list_all_tables(),
                "approved_tables": registry.list_tables(),
                "message": None,
                "errors": [str(exc)],
            },
            status_code=422,
        )


@app.post("/load", response_class=HTMLResponse)
async def load(
    request: Request,
    table_name: str = Form(...),
    write_mode: str = Form("append"),
):
    try:
        entry = registry.get_table(table_name)
        if entry is None:
            raise ValueError(f"Table '{table_name}' is not registered")
        columns = registry.get_columns(table_name)
        if not columns:
            raise ValueError(f"No columns registered for '{table_name}'")
        result = load_to_file(entry, columns, write_mode)
        message = (
            f"Loaded {result['valid']} valid row(s), rejected {result['invalid']} "
            f"to {result['path']}"
        )
        return templates.TemplateResponse(
            request,
            "registry.html",
            {
                "request": request,
                "tables": registry.list_all_tables(),
                "approved_tables": registry.list_tables(),
                "message": message,
                "errors": result["invalid_records"],
            },
        )
    except Exception as exc:
        return templates.TemplateResponse(
            request,
            "registry.html",
            {
                "request": request,
                "tables": registry.list_all_tables(),
                "approved_tables": registry.list_tables(),
                "message": None,
                "errors": [str(exc)],
            },
            status_code=400,
        )


@app.get("/api/registry")
async def api_registry():
    return {
        "tables": registry.list_all_tables(),
        "columns": registry._read(registry.column_path),
    }


@app.post("/approve", response_class=HTMLResponse)
async def approve(
    request: Request,
    table_name: str = Form(...),
    approver: str = Form(...),
):
    try:
        entry = registry.approve_table(table_name, approver)
        message = f"Approved {entry['schema_name']}.{entry['table_name']} by {approver}"
        return templates.TemplateResponse(
            request,
            "registry.html",
            {
                "request": request,
                "tables": registry.list_all_tables(),
                "approved_tables": registry.list_tables(),
                "message": message,
                "errors": [],
            },
        )
    except MetadataError as exc:
        return templates.TemplateResponse(
            request,
            "registry.html",
            {
                "request": request,
                "tables": registry.list_all_tables(),
                "approved_tables": registry.list_tables(),
                "message": None,
                "errors": [str(exc)],
            },
            status_code=422,
        )


@app.post("/reject", response_class=HTMLResponse)
async def reject(
    request: Request,
    table_name: str = Form(...),
    approver: str = Form(...),
    reason: str = Form(""),
):
    try:
        entry = registry.reject_table(table_name, approver, reason)
        message = f"Rejected {entry['schema_name']}.{entry['table_name']}"
        return templates.TemplateResponse(
            request,
            "registry.html",
            {
                "request": request,
                "tables": registry.list_all_tables(),
                "approved_tables": registry.list_tables(),
                "message": message,
                "errors": [],
            },
        )
    except MetadataError as exc:
        return templates.TemplateResponse(
            request,
            "registry.html",
            {
                "request": request,
                "tables": registry.list_all_tables(),
                "approved_tables": registry.list_tables(),
                "message": None,
                "errors": [str(exc)],
            },
            status_code=422,
        )


def main():
    uvicorn.run(
        "phenom_etl.ui.app:app",
        host=os.getenv("UI_HOST", "0.0.0.0"),
        port=int(os.getenv("UI_PORT", "8001")),
        reload=os.getenv("UI_RELOAD", "false").lower() == "true",
    )


if __name__ == "__main__":
    main()
