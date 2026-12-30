import argparse
import logging
import sys

from .config import load_jobs
from .metadata import normalize_metadata, read_registry, sync_metadata
from .redshift import redshift_connection, insert_rows
from .sources import api_metadata, read_source


def run_job(job, target_override=None):
    target = dict(job.target)
    if target_override:
        target.update(target_override)

    with redshift_connection(target) as connection:
        count = insert_rows(connection, target, read_source(job.source))
    logging.info("Job '%s' inserted %d row(s)", job.name, count)
    return count


def run_api_metadata_job(job):
    source = job.source
    target = dict(job.target)
    entries = normalize_metadata(
        api_metadata(source),
        default_schema=target.get("metadata_schema", "public"),
    )

    with redshift_connection(target) as connection:
        sync_metadata(
            connection,
            target.get("metadata_schema", "public"),
            entries,
        )

        total = 0
        for entry in entries:
            url = entry["api_url"] or source.get("url")
            if not url:
                raise ValueError(
                    f"Metadata entry '{entry['table_name']}' has no api_url and source.url is unset"
                )
            url = url.replace("{schema_name}", entry["schema_name"])
            url = url.replace("{table_name}", entry["table_name"])
            api_source = {
                "type": "api",
                "url": url,
                "headers": source.get("headers"),
                "token": source.get("token"),
                "params": source.get("params"),
                "timeout_seconds": source.get("timeout_seconds", 30),
                "data_path": entry["data_path"] or source.get("data_path"),
            }
            table_target = dict(target)
            table_target["schema"] = entry["schema_name"]
            table_target["table"] = entry["table_name"]
            table_target["columns"] = [column["name"] for column in entry["columns"]]
            table_target["truncate"] = bool(source.get("truncate", False))
            table_target["batch_size"] = int(source.get("batch_size", 500))
            count = insert_rows(connection, table_target, read_source(api_source))
            total += count
            logging.info(
                "Job '%s' inserted %d row(s) into %s.%s",
                job.name,
                count,
                entry["schema_name"],
                entry["table_name"],
            )
    logging.info("Metadata job '%s' inserted %d row(s)", job.name, total)
    return total


def run_registry_job(job):
    target = dict(job.target)
    metadata_schema = job.source.get("metadata_schema", "public")
    metadata_table = job.source.get("metadata_table", "etl_table_metadata")
    column_table = job.source.get("column_metadata_table", "etl_column_metadata")

    with redshift_connection(target) as connection:
        entries = read_registry(
            connection,
            metadata_schema,
            metadata_table,
            column_table,
        )
        total = 0
        for entry in entries:
            source = dict(entry["source_config"])
            source["type"] = entry["load_type"]
            table_target = dict(target)
            table_target["schema"] = entry["schema_name"]
            table_target["table"] = entry["table_name"]
            table_target["columns"] = [column["name"] for column in entry["columns"]]
            table_target["truncate"] = bool(source.pop("truncate", False))
            table_target["batch_size"] = int(source.pop("batch_size", 500))

            count = insert_rows(connection, table_target, read_source(source))
            total += count
            logging.info(
                "Registry job '%s' inserted %d row(s) into %s.%s",
                job.name,
                count,
                entry["schema_name"],
                entry["table_name"],
            )
    logging.info("Registry job '%s' inserted %d row(s)", job.name, total)
    return total


def build_parser():
    parser = argparse.ArgumentParser(
        description="Load CSV, SQL Server, or API data into Amazon Redshift"
    )
    parser.add_argument("config", help="Path to a JSON jobs configuration")
    parser.add_argument("--job", action="append", dest="jobs", help="Run only this job (repeatable)")
    parser.add_argument("--dry-run", action="store_true", help="Read and validate source rows without loading")
    parser.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    try:
        jobs = load_jobs(args.config)
        selected = set(args.jobs or [])
        for job in jobs:
            if selected and job.name not in selected:
                continue
            if args.dry_run:
                if job.source.get("type") == "metadata":
                    with redshift_connection(job.target) as connection:
                        entries = read_registry(
                            connection,
                            job.source.get("metadata_schema", "public"),
                            job.source.get("metadata_table", "etl_table_metadata"),
                            job.source.get("column_metadata_table", "etl_column_metadata"),
                        )
                    logging.info(
                        "Dry run '%s': would process %d active metadata table(s)",
                        job.name,
                        len(entries),
                    )
                elif job.source.get("type") == "api" and job.source.get("metadata_url"):
                    entries = normalize_metadata(api_metadata(job.source))
                    logging.info(
                        "Dry run '%s': would create or update %d metadata table(s)",
                        job.name,
                        len(entries),
                    )
                else:
                    count = sum(1 for _ in read_source(job.source))
                    logging.info("Dry run '%s': would load %d row(s)", job.name, count)
            elif job.source.get("type") == "metadata":
                run_registry_job(job)
            elif job.source.get("type") == "api" and job.source.get("metadata_url"):
                run_api_metadata_job(job)
            else:
                run_job(job)
        return 0
    except Exception as exc:
        logging.error("%s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
