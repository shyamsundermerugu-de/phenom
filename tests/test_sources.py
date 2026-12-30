import csv
from pathlib import Path

from phenom_etl.sources import csv_source


def test_csv_source_reads_rows(tmp_path: Path):
    path = tmp_path / "customers.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["customer_id", "name"])
        writer.writeheader()
        writer.writerow({"customer_id": "1", "name": "Ada"})

    rows = list(csv_source({"path": str(path)}))

    assert rows == [{"customer_id": "1", "name": "Ada"}]
