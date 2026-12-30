from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

import psycopg
from psycopg import sql


class RedshiftError(RuntimeError):
    pass


def _require(config: Mapping[str, Any], *keys: str) -> None:
    missing = [key for key in keys if not config.get(key)]
    if missing:
        raise ValueError(f"Missing required target setting(s): {', '.join(missing)}")


@contextmanager
def redshift_connection(config: Mapping[str, Any]):
    _require(config, "host", "database", "user", "password")
    connection = psycopg.connect(
        host=config["host"],
        port=int(config.get("port", 5439)),
        dbname=config["database"],
        user=config["user"],
        password=config["password"],
        sslmode=config.get("sslmode", "require"),
        connect_timeout=int(config.get("connect_timeout", 10)),
    )
    try:
        yield connection
    finally:
        connection.close()


def table_name(schema: str, table: str) -> sql.Composed:
    return sql.SQL(".").join(sql.Identifier(part) for part in (schema, table))


def insert_rows(
    connection: psycopg.Connection,
    target: Mapping[str, Any],
    rows: Iterator[Mapping[str, Any]],
) -> int:
    _require(target, "schema", "table", "columns")
    columns = list(target["columns"])
    batch_size = int(target.get("batch_size", 500))
    count = 0

    full_table = table_name(target["schema"], target["table"])
    insert = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        full_table,
        sql.SQL(", ").join(sql.Identifier(column) for column in columns),
        sql.SQL(", ").join(sql.Placeholder() for _ in columns),
    )

    count = 0
    batch: list[tuple[Any, ...]] = []
    with connection.cursor() as cursor:
        if target.get("truncate", False):
            cursor.execute(sql.SQL("TRUNCATE TABLE {}").format(full_table))

        for row in rows:
            try:
                batch.append(tuple(row[column] for column in columns))
            except KeyError as exc:
                raise RedshiftError(
                    f"Source row is missing target column '{exc.args[0]}'"
                ) from exc

            if len(batch) >= batch_size:
                cursor.executemany(insert, batch)
                count += len(batch)
                batch.clear()

        if batch:
            cursor.executemany(insert, batch)
            count += len(batch)

    connection.commit()
    return count
