import json
from pathlib import Path
import os

from phenom_etl.registry import MetadataRegistry
from phenom_etl.ui.app import load_to_file, validate_record
from phenom_etl.sources import database_source, SourceError


def test_register_and_load_file(tmp_path: Path):
    table_path = tmp_path / "tables.json"
    column_path = tmp_path / "columns.json"
    registry = MetadataRegistry(table_path, column_path)

    source_file = tmp_path / "orders.csv"
    source_file.write_text(
        "order_id,description,amount\n"
        "1001,Consulting,125.50\n"
        "1002,Support,50.00\n",
        encoding="utf-8",
    )

    entry = registry.register(
        schema_name="public",
        table_name="orders",
        source_name="orders_file",
        load_type="file",
        source_config={"path": str(source_file)},
        columns=[
            {"name": "order_id", "type": "BIGINT", "nullable": False},
            {"name": "description", "type": "VARCHAR(256)", "nullable": True},
            {"name": "amount", "type": "DECIMAL(18,2)", "nullable": True},
        ],
        primary_keys=["order_id"],
    )

    assert entry["primary_keys"] == ["order_id"]
    assert registry.get_columns("orders")[0]["column_name"] == "order_id"


def test_validate_metadata_record():
    columns = [
        {"column_name": "business_id", "data_type": "BIGINT", "nullable": False},
        {"column_name": "name", "data_type": "VARCHAR(256)", "nullable": True},
    ]
    assert validate_record({"business_id": 1, "name": "Test"}, columns) == []
    assert "business_id is required" in validate_record(
        {"business_id": None, "name": "Test"},
        columns,
    )


def test_load_csv_metadata_entry_to_jsonl(tmp_path: Path, monkeypatch):
    source_file = tmp_path / "source.csv"
    source_file.write_text(
        "business_id,name\n1001,Sample A\n1002,Sample B\n",
        encoding="utf-8",
    )
    output_file = tmp_path / "loaded.jsonl"
    monkeypatch.setenv("UI_OUTPUT_FILE", str(output_file))

    entry = {
        "schema_name": "public",
        "table_name": "business",
        "source_name": "business_file",
        "load_type": "file",
        "source_config": {"path": str(source_file)},
        "primary_keys": ["business_id"],
        "active": True,
    }
    columns = [
        {"column_name": "business_id", "data_type": "BIGINT", "nullable": False},
        {"column_name": "name", "data_type": "VARCHAR(256)", "nullable": True},
    ]

    result = load_to_file(entry, columns, "replace")

    assert result["valid"] == 2
    assert result["invalid"] == 0
    lines = output_file.read_text(encoding="utf-8").splitlines()
    assert json.loads(lines[0])["table"] == "business"


def test_registration_requires_approval(tmp_path: Path):
    table_path = tmp_path / "tables.json"
    column_path = tmp_path / "columns.json"
    registry = MetadataRegistry(table_path, column_path)
    source_file = tmp_path / "source.csv"
    source_file.write_text("business_id,name\n1,Test\n", encoding="utf-8")

    entry = registry.register(
        schema_name="public",
        table_name="business",
        source_name="business_file",
        load_type="file",
        source_config={"path": str(source_file)},
        columns=[
            {"name": "business_id", "type": "BIGINT", "nullable": False},
            {"name": "name", "type": "VARCHAR(256)", "nullable": True},
        ],
        primary_keys=["business_id"],
    )

    assert entry["validation_status"] == "validated"
    assert entry["status"] == "pending"
    assert entry["active"] is False
    assert registry.get_table("business") is None

    approved = registry.approve_table("business", "Data Owner")
    assert approved["status"] == "approved"
    assert approved["active"] is True
    assert registry.get_table("business")["approved_by"] == "Data Owner"


def test_register_supported_source_subtypes(tmp_path: Path):
    registry = MetadataRegistry(tmp_path / "tables.json", tmp_path / "columns.json")
    source_file = tmp_path / "data.json"
    source_file.write_text('[{"business_id":1,"name":"Test"}]', encoding="utf-8")

    entry = registry.register(
        schema_name="public",
        table_name="configured_source",
        source_name="configured_file",
        load_type="file",
        source_config={"path": str(source_file), "format": "json"},
        columns=[
            {"name": "business_id", "type": "BIGINT", "nullable": False},
            {"name": "name", "type": "VARCHAR(256)", "nullable": True},
        ],
        primary_keys=["business_id"],
        source_category="file",
        source_subtype="json",
    )
    assert entry["source_category"] == "file"
    assert entry["source_subtype"] == "json"

    database_entry = registry.register(
        schema_name="public",
        table_name="database_source",
        source_name="oracle_source",
        load_type="database",
        source_config={
            "host": "oracle.example",
            "database": "business",
            "query": "SELECT 1 FROM dual",
        },
        columns=[{"name": "business_id", "type": "BIGINT", "nullable": False}],
        primary_keys=["business_id"],
        source_category="database",
        source_subtype="oracle",
    )
    assert database_entry["source_subtype"] == "oracle"


def test_sqlserver_category_maps_only_to_sqlserver(tmp_path: Path):
    registry = MetadataRegistry(tmp_path / "tables.json", tmp_path / "columns.json")
    entry = registry.register(
        schema_name="public",
        table_name="sql_source",
        source_name="sqlserver_source",
        load_type="sqlserver",
        source_config={
            "host": "sql.example",
            "port": 1433,
            "database": "source_db",
            "query": "SELECT * FROM dbo.source_table",
        },
        columns=[{"name": "business_id", "type": "BIGINT", "nullable": False}],
        primary_keys=["business_id"],
        source_category="sqlserver",
        source_subtype="sqlserver",
    )

    assert entry["source_category"] == "sqlserver"
    assert entry["source_subtype"] == "sqlserver"
    assert entry["load_type"] == "sqlserver"


def test_cascading_source_categories_are_separate():
    from phenom_etl.registry import SOURCE_SUBTYPES

    assert SOURCE_SUBTYPES["file"] == {"csv", "json", "xml", "txt", "dat"}
    assert SOURCE_SUBTYPES["database"] == {
        "sqlserver",
        "oracle",
        "snowflake",
        "teradata",
        "informatica",
    }
    assert {"kafka", "pubsub", "flink"} <= SOURCE_SUBTYPES["streaming"]


def test_database_source_rejects_unresolved_placeholders():
    try:
        list(database_source({
            "host": "oracle.example",
            "database": "source_db",
            "query": "SELECT * FROM source_table",
            "subtype": "oracle",
            "user": "${DATABASE_USER}",
        }))
    except SourceError as exc:
        assert "unresolved environment placeholders" in str(exc).lower()
    else:
        assert False, "unresolved Oracle placeholders should be rejected"
