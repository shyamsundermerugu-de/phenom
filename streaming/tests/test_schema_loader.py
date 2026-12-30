import base64
import importlib.util
import os
import sys
from pathlib import Path

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")

import boto3


MODULE_PATH = Path(__file__).parents[1] / "lambda" / "schema_loader.py"
SPEC = importlib.util.spec_from_file_location("schema_loader", MODULE_PATH)
schema_loader = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(schema_loader)


def test_identifier_rejects_sql_injection():
    try:
        schema_loader.identifier("employee; drop table employee")
    except ValueError:
        return
    assert False, "unsafe identifier should be rejected"


def test_validate_records_uses_metadata(monkeypatch):
    columns = [
        {"name": "employee_id", "type": "BIGINT", "nullable": False},
        {"name": "name", "type": "VARCHAR(256)", "nullable": True},
    ]
    valid = schema_loader.validate_records(
        [{"employee_id": 1, "name": "Ada"}],
        columns,
    )
    assert valid == [{"employee_id": 1, "name": "Ada"}]


def test_validate_records_rejects_missing_required(monkeypatch):
    monkeypatch.setenv("DLQ_BUCKET", "")
    columns = [
        {"name": "employee_id", "type": "BIGINT", "nullable": False},
    ]
    valid = schema_loader.validate_records([{"name": "Ada"}], columns)
    assert valid == []


def test_validate_records_rejects_null_required_and_bad_types(monkeypatch):
    monkeypatch.setenv("DLQ_BUCKET", "")
    columns = [
        {"name": "employee_id", "type": "BIGINT", "nullable": False},
        {"name": "name", "type": "VARCHAR(5)", "nullable": False},
    ]
    valid = schema_loader.validate_records(
        [
            {"employee_id": None, "name": "Ada"},
            {"employee_id": 1, "name": "Alexandria"},
        ],
        columns,
    )
    assert valid == []


def test_validate_records_accepts_valid_employee(monkeypatch):
    monkeypatch.setenv("DLQ_BUCKET", "")
    columns = [
        {"name": "employee_id", "type": "BIGINT", "nullable": False},
        {"name": "name", "type": "VARCHAR(256)", "nullable": True},
        {"name": "active", "type": "BOOLEAN", "nullable": True},
    ]
    valid = schema_loader.validate_records(
        [{"employee_id": 1001, "name": "Ada", "active": True}],
        columns,
    )
    assert valid == [{"employee_id": 1001, "name": "Ada", "active": True}]
