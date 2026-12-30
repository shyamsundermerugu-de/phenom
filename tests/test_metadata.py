import pytest
from pathlib import Path

from phenom_etl.metadata import normalize_metadata
from phenom_etl.sources import file_source


def test_normalize_metadata_defaults_schema_and_columns():
    entries = normalize_metadata(
        [
            {
                "table_name": "customers",
                "columns": [
                    {"name": "customer_id", "type": "BIGINT", "nullable": False},
                    "name",
                ],
            }
        ],
        default_schema="business",
    )

    assert entries[0]["schema_name"] == "business"
    assert entries[0]["columns"][0]["ordinal"] == 1
    assert entries[0]["columns"][1]["type"] == "VARCHAR(256)"


def test_normalize_metadata_rejects_unknown_data_type():
    with pytest.raises(ValueError, match="unsupported Redshift data type"):
        normalize_metadata(
            [{"table_name": "bad", "columns": [{"name": "value", "type": "evil; drop"}]}]
        )


def test_file_source_supports_glob(tmp_path: Path):
    (tmp_path / "one.csv").write_text("id,name\n1,Ada\n", encoding="utf-8")
    (tmp_path / "two.csv").write_text("id,name\n2,Grace\n", encoding="utf-8")

    rows = list(file_source({"path": str(tmp_path / "*.csv")}))

    assert rows == [
        {"id": "1", "name": "Ada"},
        {"id": "2", "name": "Grace"},
    ]
