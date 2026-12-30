import json
import os
import re
import urllib.parse
import base64
from decimal import Decimal, InvalidOperation
from typing import Any

import boto3


s3 = boto3.client("s3")
redshift_data = boto3.client("redshift-data")

SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
SAFE_TYPE = re.compile(
    r"^(?:VARCHAR\(\d+\)|CHAR\(\d+\)|BIGINT|INTEGER|SMALLINT|"
    r"DECIMAL\(\d+(?:,\d+)?\)|NUMERIC\(\d+(?:,\d+)?\)|"
    r"BOOLEAN|DATE|TIMESTAMP|TIMESTAMPTZ|REAL|DOUBLE PRECISION|"
    r"SUPER)$",
    re.IGNORECASE,
)


def identifier(value: str) -> str:
    if not SAFE_IDENTIFIER.fullmatch(value):
        raise ValueError(f"Unsafe SQL identifier: {value}")
    return value


def execute(sql: str, parameters: list[dict[str, Any]] | None = None) -> dict:
    request = {
        "Database": os.environ["REDSHIFT_DATABASE"],
        "SecretArn": os.environ["REDSHIFT_SECRET_ARN"],
        "Sql": sql,
    }
    if parameters:
        request["Parameters"] = parameters
    response = redshift_data.execute_statement(**request)
    return wait_for_statement(response["Id"])


def wait_for_statement(statement_id: str) -> dict:
    waiter = redshift_data.get_waiter("statement_executed")
    waiter.wait(Id=statement_id)
    return redshift_data.describe_statement(Id=statement_id)


def fetch_records(sql: str) -> list[list[Any]]:
    response = redshift_data.execute_statement(
        Database=os.environ["REDSHIFT_DATABASE"],
        SecretArn=os.environ["REDSHIFT_SECRET_ARN"],
        Sql=sql,
    )
    result = wait_for_statement(response["Id"])
    if result["Status"] == "FAILED":
        raise RuntimeError(result.get("Error", "Redshift Data API statement failed"))

    records = []
    next_token = None
    while True:
        args = {"Id": response["Id"]}
        if next_token:
            args["NextToken"] = next_token
        page = redshift_data.get_statement_result(**args)
        records.extend([[field.get("stringValue") for field in row] for row in page["Records"]])
        next_token = page.get("NextToken")
        if not next_token:
            break
    return records


def validate_value(value: Any, data_type: str) -> bool:
    if value is None:
        return True
    data_type = data_type.upper()
    if data_type.startswith("VARCHAR") or data_type.startswith("CHAR"):
        match = re.match(r"^(?:VARCHAR|CHAR)\((\d+)\)$", data_type)
        if match and isinstance(value, str):
            return len(value) <= int(match.group(1))
        return isinstance(value, str)
    if data_type == "SUPER":
        return isinstance(value, (dict, list))
    if data_type in ("BIGINT", "INTEGER", "SMALLINT"):
        try:
            int(value)
            return True
        except (TypeError, ValueError):
            return False
    if data_type.startswith(("DECIMAL", "NUMERIC")):
        try:
            decimal_value = Decimal(str(value))
            match = re.match(r"^(?:DECIMAL|NUMERIC)\((\d+)(?:,(\d+))?\)$", data_type)
            if not match:
                return True
            precision = int(match.group(1))
            scale = int(match.group(2) or 0)
            digits = len(decimal_value.as_tuple().digits)
            return digits <= precision and decimal_value.as_tuple().exponent >= -scale
        except (InvalidOperation, TypeError, ValueError):
            return False
    if data_type == "BOOLEAN":
        return isinstance(value, bool) or str(value).lower() in ("true", "false", "1", "0")
    if data_type in ("REAL", "DOUBLE PRECISION"):
        try:
            float(value)
            return True
        except (TypeError, ValueError):
            return False
    if data_type in ("DATE", "TIMESTAMP", "TIMESTAMPTZ"):
        if not isinstance(value, str):
            return False
        pattern = r"^\d{4}-\d{2}-\d{2}"
        if data_type == "DATE":
            return re.match(pattern + r"$", value) is not None
        return re.match(pattern + r"(?:[T\s]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?$", value) is not None
    return True


def read_registry(table_name: str) -> tuple[str, list[dict[str, str]]]:
    metadata_schema = os.environ.get("METADATA_SCHEMA", "public")
    identifier(metadata_schema)
    identifier(table_name)

    table_rows = fetch_records(
        f"SELECT source_name, active FROM {identifier(metadata_schema)}.etl_table_metadata "
        f"WHERE table_name = '{table_name.replace(chr(39), chr(39) * 2)}' "
        "LIMIT 1"
    )
    if not table_rows or table_rows[0][1].lower() != "true":
        raise ValueError(f"No active metadata entry for table '{table_name}'")

    column_rows = fetch_records(
        f"SELECT column_name, data_type, nullable "
        f"FROM {identifier(metadata_schema)}.etl_column_metadata "
        f"WHERE table_name = '{table_name.replace(chr(39), chr(39) * 2)}' "
        "ORDER BY ordinal_position"
    )
    if not column_rows:
        raise ValueError(f"No column metadata for table '{table_name}'")

    columns = []
    for name, data_type, nullable in column_rows:
        identifier(name)
        if not SAFE_TYPE.fullmatch(data_type):
            raise ValueError(f"Unsupported Redshift data type '{data_type}'")
        columns.append({"name": name, "type": data_type, "nullable": nullable.lower() == "true"})
    return table_rows[0][0], columns


def ensure_table(schema: str, table: str, columns: list[dict[str, str]]) -> None:
    identifier(schema)
    identifier(table)
    definitions = []
    for column in columns:
        declaration = f"{identifier(column['name'])} {column['type']}"
        if not column["nullable"]:
            declaration += " NOT NULL"
        definitions.append(declaration)
    execute(f"CREATE TABLE IF NOT EXISTS {identifier(schema)}.{identifier(table)} ({', '.join(definitions)})")

    existing_rows = fetch_records(
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_schema = '{schema}' AND table_name = '{table}'"
    )
    existing = {row[0].lower() for row in existing_rows}
    for column in columns:
        if column["name"].lower() not in existing:
            execute(
                f"ALTER TABLE {identifier(schema)}.{identifier(table)} "
                f"ADD COLUMN {identifier(column['name'])} {column['type']}"
            )


def parse_partition(record: dict[str, Any]) -> tuple[str, str]:
    table = record.get("_table")
    schema = record.get("_schema", os.environ.get("TARGET_SCHEMA", "public"))
    if not table:
        raise ValueError("Spark record missing _table")
    identifier(schema)
    identifier(table)
    return schema, table


def read_s3_jsonl(bucket: str, key: str) -> list[dict[str, Any]]:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    records = []
    for line in body.splitlines():
        if line:
            records.append(json.loads(line))
    return records


def validate_records(records: list[dict[str, Any]], columns: list[dict[str, str]]) -> list[dict]:
    valid = []
    invalid = []
    allowed = {column["name"] for column in columns}
    for record in records:
        payload = {key: value for key, value in record.items() if not key.startswith("_")}
        errors = []
        for column in columns:
            name = column["name"]
            if name not in payload:
                if not column["nullable"]:
                    errors.append(f"missing required column {name}")
            elif payload[name] is None and not column["nullable"]:
                errors.append(f"required column {name} cannot be null")
            elif not validate_value(payload[name], column["type"]):
                errors.append(f"invalid {column['type']} value for {name}")
        unknown = sorted(set(payload) - allowed)
        if unknown:
            errors.append(f"unknown columns: {', '.join(unknown)}")
        if errors:
            invalid.append({"record": record, "errors": errors})
        else:
            valid.append(payload)
    if invalid:
        dlq_bucket = os.environ.get("DLQ_BUCKET")
        if dlq_bucket:
            key = f"invalid/{os.environ.get('AWS_REQUEST_ID', 'request')}.json"
            s3.put_object(
                Bucket=dlq_bucket,
                Key=key,
                Body=json.dumps(invalid, default=str).encode("utf-8"),
            )
    return valid


def rewrite_s3_valid(bucket: str, source_key: str, valid_records: list[dict]) -> str:
    key = f"validated/{source_key.split('/')[-1]}"
    body = "\n".join(json.dumps(record, default=str) for record in valid_records)
    s3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"), ContentType="application/x-ndjson")
    return key


def handler(event, context):
    if event.get("eventSource") in ("aws:kafka", "self-managed-kafka"):
        return kafka_handler(event, context)

    loaded = 0
    invalid = 0
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        if not key.startswith("raw/"):
            continue

        records = read_s3_jsonl(bucket, key)
        if not records:
            continue
        schema, table = parse_partition(records[0])
        _, columns = read_registry(table)
        ensure_table(schema, table, columns)
        valid = validate_records(records, columns)
        invalid += len(records) - len(valid)
        if not valid:
            continue

        validated_key = rewrite_s3_valid(bucket, key, valid)
        copy_sql = (
            f"COPY {identifier(schema)}.{identifier(table)} "
            f"FROM 's3://{bucket}/{validated_key}' "
            f"IAM_ROLE '{os.environ['REDSHIFT_IAM_ROLE']}' "
            "FORMAT AS JSON 'auto'"
        )
        execute(copy_sql)
        loaded += len(valid)

    return {"loaded": loaded, "invalid": invalid}


def kafka_handler(event, context):
    records_by_table: dict[str, list[dict[str, Any]]] = {}
    topic_table_map = json.loads(os.environ.get("TOPIC_TABLE_MAP", "{}"))
    for kafka_record in event.get("records", {}).values():
        for item in kafka_record:
            topic = item.get("topic", "")
            table = item.get("_table") or topic_table_map.get(topic)
            if not table:
                continue
            payload = base64.b64decode(item["value"]).decode("utf-8")
            record = json.loads(payload)
            record["_schema"] = record.get("_schema", os.environ.get("TARGET_SCHEMA", "public"))
            record["_table"] = table
            records_by_table.setdefault(table, []).append(record)

    loaded = 0
    invalid = 0
    for table, records in records_by_table.items():
        schema = records[0]["_schema"]
        _, columns = read_registry(table)
        ensure_table(schema, table, columns)
        valid = validate_records(records, columns)
        invalid += len(records) - len(valid)
        if not valid:
            continue

        names = [column["name"] for column in columns]
        placeholders = ", ".join(["%s"] * len(names))
        statements = []
        for record in valid:
            values = []
            for name in names:
                value = record.get(name)
                if value is None:
                    values.append("NULL")
                elif isinstance(value, (dict, list)):
                    values.append("'" + json.dumps(value).replace("'", "''") + "'")
                else:
                    values.append("'" + str(value).replace("'", "''") + "'")
            statements.append(
                f"INSERT INTO {identifier(schema)}.{identifier(table)} "
                f"({', '.join(identifier(name) for name in names)}) "
                f"VALUES ({', '.join(values)})"
            )

        response = redshift_data.batch_execute_statement(
            Database=os.environ["REDSHIFT_DATABASE"],
            SecretArn=os.environ["REDSHIFT_SECRET_ARN"],
            Sqls=statements,
        )
        wait_for_statement(response["Id"])
        loaded += len(valid)
    return {"loaded": loaded, "invalid": invalid}
