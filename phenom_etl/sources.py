import csv
import glob
import json
from pathlib import Path
from collections.abc import Iterator, Mapping
from typing import Any

import requests


class SourceError(RuntimeError):
    pass


def _require(config: Mapping[str, Any], *keys: str) -> None:
    missing = [key for key in keys if not config.get(key)]
    if missing:
        raise ValueError(f"Missing required source setting(s): {', '.join(missing)}")


def csv_source(config: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    _require(config, "path")
    encoding = config.get("encoding", "utf-8-sig")
    delimiter = config.get("delimiter", ",")
    with open(config["path"], "r", encoding=encoding, newline="") as handle:
        yield from csv.DictReader(handle, delimiter=delimiter)


def file_source(config: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    _require(config, "path")
    paths = sorted(glob.glob(str(config["path"])))
    if not paths:
        raise SourceError(f"No files matched path '{config['path']}'")
    file_format = str(config.get("format", "")).lower()
    for path in paths:
        suffix = file_format or Path(path).suffix.lower().lstrip(".")
        if suffix in ("csv", "txt", "dat"):
            delimiter = config.get("delimiter", "|" if suffix in ("txt", "dat") else ",")
            yield from csv_source({**config, "path": path, "delimiter": delimiter})
        elif suffix == "json":
            with open(path, "r", encoding=config.get("encoding", "utf-8")) as handle:
                data = json.load(handle)
            if isinstance(data, list):
                yield from data
            elif isinstance(data, dict):
                yield data
            else:
                raise SourceError("JSON file must contain an object or array")
        elif suffix == "xml":
            import xml.etree.ElementTree as ET
            root = ET.parse(path).getroot()
            record_tag = config.get("record_tag", root.tag.split("}")[-1])
            for element in root.iter():
                if element.tag.split("}")[-1] == record_tag:
                    yield {
                        child.tag.split("}")[-1]: child.text
                        for child in element
                    }
        else:
            raise SourceError(f"Unsupported file format: {suffix}")


def sqlserver_source(config: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    try:
        import pyodbc
    except ImportError as exc:
        raise SourceError("pyodbc is required for SQL Server sources") from exc

    _require(config, "host", "database", "query")
    port = config.get("port", 1433)
    connection_string = (
        f"DRIVER={{{config.get('driver', 'ODBC Driver 18 for SQL Server')}}};"
        f"SERVER={config['host']},{port};"
        f"DATABASE={config['database']};"
        f"UID={config.get('user', '')};PWD={config.get('password', '')};"
        f"Encrypt={config.get('encrypt', 'yes')};"
        f"TrustServerCertificate={config.get('trust_server_certificate', 'no')}"
    )

    with pyodbc.connect(connection_string) as connection:
        cursor = connection.cursor()
        cursor.execute(config["query"], config.get("parameters", []))
        columns = [column[0] for column in cursor.description]
        fetch_size = int(config.get("fetch_size", 1000))
        while True:
            rows = cursor.fetchmany(fetch_size)
            if not rows:
                break
            for row in rows:
                yield dict(zip(columns, row))


def database_source(config: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    _require(config, "host", "database", "query")
    subtype = str(config.get("subtype", "")).lower()
    unresolved = [
        key
        for key, value in config.items()
        if isinstance(value, str) and "${" in value
    ]
    if unresolved:
        raise SourceError(
            "Database source has unresolved environment placeholders in: "
            + ", ".join(unresolved)
            + ". Set the corresponding environment variables before loading."
        )

    if subtype == "oracle" and not config.get("dsn") and not config.get("driver"):
        try:
            import oracledb
        except ImportError as exc:
            raise SourceError(
                "Oracle native loading requires the 'oracledb' package "
                "(pip install oracledb). Alternatively set 'dsn' or 'driver' "
                "and use a configured Oracle ODBC driver."
            ) from exc

        host = str(config["host"])
        port = int(config.get("port", 1521))
        service_name = str(config.get("service_name", config["database"]))
        dsn = oracledb.makedsn(host, port, service_name=service_name)
        connection = oracledb.connect(
            user=config.get("user", ""),
            password=config.get("password", ""),
            dsn=dsn,
        )
        try:
            cursor = connection.cursor()
            cursor.execute(config["query"], config.get("parameters", []))
            columns = [column[0] for column in cursor.description]
            fetch_size = int(config.get("fetch_size", 1000))
            while True:
                rows = cursor.fetchmany(fetch_size)
                if not rows:
                    break
                for row in rows:
                    yield dict(zip(columns, row))
        finally:
            connection.close()
        return

    try:
        import pyodbc
    except ImportError as exc:
        raise SourceError("pyodbc is required for ODBC database sources") from exc

    drivers = {
        "oracle": None,
        "snowflake": "SnowflakeDSIIDriver",
        "teradata": "Teradata Database ODBC Driver",
        "informatica": "ODBC Driver",
    }
    dsn = config.get("dsn")
    if dsn:
        connection_string = f"DSN={dsn};UID={config.get('user', '')};PWD={config.get('password', '')}"
    else:
        driver = config.get("driver", drivers.get(subtype))
        if not driver:
            raise SourceError(
                "Oracle ODBC requires 'dsn' or an installed 'driver' name "
                "(for example a vendor-provided Oracle ODBC driver). "
                "The native 'oracledb' package is also supported."
            )
        connection_string = (
            f"DRIVER={{{driver}}};"
            f"SERVER={config['host']};"
            f"DATABASE={config['database']};"
            f"UID={config.get('user', '')};PWD={config.get('password', '')}"
        )
    try:
        connection = pyodbc.connect(connection_string)
    except pyodbc.Error as exc:
        raise SourceError(
            f"Could not connect to {subtype or 'database'} using ODBC: {exc}"
        ) from exc
    with connection:
        cursor = connection.cursor()
        cursor.execute(config["query"], config.get("parameters", []))
        columns = [column[0] for column in cursor.description]
        fetch_size = int(config.get("fetch_size", 1000))
        while True:
            rows = cursor.fetchmany(fetch_size)
            if not rows:
                break
            for row in rows:
                yield dict(zip(columns, row))


def api_source(config: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    _require(config, "url")
    timeout = int(config.get("timeout_seconds", 30))
    headers = dict(config.get("headers", {}))
    if config.get("token"):
        headers.setdefault("Authorization", f"Bearer {config['token']}")

    response = requests.get(
        config["url"],
        headers=headers,
        params=config.get("params"),
        timeout=timeout,
    )
    response.raise_for_status()
    data = response.json()
    data_path = config.get("data_path")
    if data_path:
        for key in data_path.split("."):
            data = data[key]

    if isinstance(data, list):
        yield from data
    elif isinstance(data, dict):
        yield data
    else:
        raise SourceError("API JSON data must be an object or array")


def api_metadata(config: Mapping[str, Any]) -> list[dict[str, Any]]:
    _require(config, "metadata_url")
    timeout = int(config.get("timeout_seconds", 30))
    headers = dict(config.get("headers", {}))
    if config.get("token"):
        headers.setdefault("Authorization", f"Bearer {config['token']}")

    response = requests.get(
        config["metadata_url"],
        headers=headers,
        params=config.get("metadata_params"),
        timeout=timeout,
    )
    response.raise_for_status()
    data = response.json()
    data_path = config.get("metadata_data_path")
    if data_path:
        for key in data_path.split("."):
            data = data[key]
    if not isinstance(data, list):
        raise SourceError("API metadata JSON must be an array")
    return data


def streaming_source(config: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    if str(config.get("transport", "")).lower() in ("kafka", "msk"):
        try:
            from kafka import KafkaConsumer
        except ImportError as exc:
            raise SourceError("kafka-python is required for Kafka/MSK streaming") from exc
        _require(config, "bootstrap_servers", "topic")
        consumer = KafkaConsumer(
            config["topic"],
            bootstrap_servers=str(config["bootstrap_servers"]).split(","),
            group_id=config.get("group_id", "phenom-file-loader"),
            auto_offset_reset=config.get("auto_offset_reset", "latest"),
            enable_auto_commit=bool(config.get("enable_auto_commit", True)),
            value_deserializer=lambda value: json.loads(value.decode("utf-8")),
            consumer_timeout_ms=int(config.get("consumer_timeout_ms", 0)) or None,
        )
        try:
            for message in consumer:
                record = message.value
                if isinstance(record, dict):
                    yield record
                elif isinstance(record, list):
                    yield from record
        finally:
            consumer.close()
        return
    _require(config, "url")
    timeout = int(config.get("timeout_seconds", 30))
    headers = dict(config.get("headers", {}))
    if config.get("token"):
        headers.setdefault("Authorization", f"Bearer {config['token']}")

    transport = str(config.get("transport", "http")).lower()
    if transport != "http":
        raise SourceError(
            f"Streaming transport '{transport}' is not implemented. "
            "Use transport 'http' for newline-delimited JSON or SSE."
        )

    with requests.get(
        config["url"],
        headers=headers,
        params=config.get("params"),
        timeout=timeout,
        stream=True,
    ) as response:
        response.raise_for_status()
        for line in response.iter_lines(decode_unicode=True):
            if not line:
                continue
            if line.startswith("data:"):
                line = line[5:].strip()
            if line == "[DONE]":
                break
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise SourceError(f"Streaming response contains invalid JSON: {line}") from exc
            if isinstance(record, dict):
                yield record
            elif isinstance(record, list):
                yield from record
            else:
                raise SourceError("Streaming JSON records must be objects")


def read_source(source: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    kind = str(source.get("type", "")).lower()
    readers = {
        "csv": csv_source,
        "file": file_source,
        "sqlserver": sqlserver_source,
        "database": database_source,
        "oracle": database_source,
        "snowflake": database_source,
        "teradata": database_source,
        "informatica": database_source,
        "api": api_source,
        "streaming": streaming_source,
    }
    if kind not in readers:
        raise ValueError(
            f"Unsupported source type '{kind}'. Expected one of: csv, sqlserver, api"
        )
    yield from readers[kind](source)
