import os
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from functools import reduce
from operator import or_

import boto3
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, _parse_datatype_string


def load_registry_config(spark: SparkSession, registry_table: str, file_path: str):
    """
    Queries the master registry table and returns (dataset_name, config_dict)
    for the incoming file name (e.g., 'orders_20261230.parquet' -> 'orders').
    """
    file_name = os.path.basename(file_path).lower()

    registry_df = spark.table(registry_table)

    # Match dataset_name present in the incoming file name
    matched_rows = (
        registry_df
        .filter(F.lit(file_name).contains(F.lower(F.col("dataset_name"))))
        .collect()
    )

    if not matched_rows:
        raise ValueError(
            f"No matching schema found in registry table '{registry_table}' for file: {file_name}"
        )

    first_row = matched_rows[0]
    dataset_name = first_row["dataset_name"]

    # Keep only rows belonging to this matched dataset
    dataset_rows = [r for r in matched_rows if r["dataset_name"] == dataset_name]

    config = {
        "target_table": first_row["target_table"],
        "primary_keys": [k.strip() for k in first_row["primary_keys"].split(",") if k.strip()],
        "stakeholders": [s.strip() for s in first_row["stakeholders"].split(",") if s.strip()],
        "columns": [
            {
                "name": row["column_name"],
                "type": row["data_type"],
                "nullable": bool(row["is_nullable"]),
            }
            for row in dataset_rows
        ],
    }

    return dataset_name, config


def build_expected_schema(columns_config: list) -> StructType:
    """Converts registry column definitions into a PySpark StructType."""
    return StructType([
        StructField(
            col["name"],
            _parse_datatype_string(col["type"]),
            nullable=col.get("nullable", True),
        )
        for col in columns_config
    ])


def cast_dataframe_to_schema(df, expected_schema: StructType):
    """
    Casts columns present in both df and expected_schema to their target types.
    Leaves any additional (new) columns untouched with their incoming types.
    """
    expected_types = {f.name: f.dataType for f in expected_schema.fields}

    cast_exprs = [
        F.col(col_name).cast(expected_types[col_name]).alias(col_name)
        if col_name in expected_types
        else F.col(col_name)
        for col_name in df.columns
    ]
    return df.select(*cast_exprs)


def send_sns_alert(subject: str, message: str, job_config: dict):
    """Publishes an alert message to the configured AWS SNS topic."""
    topic_arn = job_config["sns_topic_arn"]
    region_name = job_config.get("aws_region", "us-east-1")

    sns_client = boto3.client("sns", region_name=region_name)

    try:
        response = sns_client.publish(
            TopicArn=topic_arn,
            Subject=subject[:100],  # AWS SNS Subject limit
            Message=message,
        )
        print(f"[SNS ALERT SENT] MessageId: {response['MessageId']} | Subject: {subject}")
    except ClientError as e:
        print(f"[SNS ERROR] Failed to publish alert '{subject}': {e}")


def send_email_to_stakeholders(subject: str, body: str, recipients: list, job_config: dict):
    """Send an email notification via SMTP using settings from job_config."""
    sender = job_config["email_sender"]
    smtp_server = job_config["smtp_server"]
    smtp_port = job_config.get("smtp_port", 587)

    msg = MIMEMultipart()
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    try:
        # Uncomment when SMTP server is configured
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(job_config["smtp_user"], job_config["smtp_password"])
            server.sendmail(sender, recipients, msg.as_string())
        print(f"[EMAIL SENT] To: {recipients} | Subject: {subject}\nBody: {body}\n")
    except Exception as e:
        print(f"[EMAIL ERROR] Failed to send email: {e}")


# ------------------------------------------------------------------------------
# Main Pipeline (Existing Apache Iceberg Table)
# ------------------------------------------------------------------------------
def process_file(spark: SparkSession, s3_file_path: str, job_config: dict):
    registry_table = job_config["registry_table"]
    quarantine_base_path = job_config["quarantine_base_path"].rstrip("/")

    # 1. Read the incoming S3 file
    incoming_df = spark.read.parquet(s3_file_path)

    # 2. Look up expected schema in the master registry table for this specific file
    dataset_name, config = load_registry_config(spark, registry_table, s3_file_path)
    target_table = config["target_table"]
    primary_keys = config["primary_keys"]
    stakeholders = config["stakeholders"]

    expected_schema = build_expected_schema(config["columns"])
    non_nullable_cols = [f.name for f in expected_schema.fields if not f.nullable]

    print(f"Processing '{dataset_name}' -> Existing Iceberg table: {target_table}")

    # 2b. Cast incoming DataFrame columns to match the registry schema
    incoming_df = cast_dataframe_to_schema(incoming_df, expected_schema)

    # 3. Inspect incoming file schema (post-cast)
    incoming_cols = {f.name: f for f in incoming_df.schema.fields}
    incoming_col_names = set(incoming_cols.keys())

    # 4. Read schema directly from the existing Iceberg table
    existing_schema = spark.table(target_table).schema
    existing_col_names = {f.name for f in existing_schema.fields}

    additional_cols = incoming_col_names - existing_col_names
    missing_cols = existing_col_names - incoming_col_names

    if missing_cols:
        send_sns_alert(
            subject=f"[{dataset_name}] Schema Mismatch - Missing Columns",
            message=(
                f"Job: {job_config['job_name']}\n"
                f"Dataset: {dataset_name}\n"
                f"File: {s3_file_path}\n"
                f"Missing existing Iceberg columns: {list(missing_cols)}"
            ),
            job_config=job_config,
        )
        # Align missing columns as NULL cast to the existing Iceberg table's type
        for col_name in missing_cols:
            col_type = existing_schema[col_name].dataType
            incoming_df = incoming_df.withColumn(col_name, F.lit(None).cast(col_type))

    # 5. If additional columns exist, evolve the Iceberg table schema
    if additional_cols:
        print(f"[{dataset_name}] Adding new columns to Iceberg table: {additional_cols}")
        cols_ddl = ", ".join(
            f"`{col_name}` {incoming_cols[col_name].dataType.simpleString()}"
            for col_name in additional_cols
        )
        spark.sql(f"ALTER TABLE {target_table} ADD COLUMNS ({cols_ddl})")

    # 6 & 7. Validate non-nullable columns; quarantine nulls and send SNS + email
    null_conditions = [
        F.col(c).isNull() for c in non_nullable_cols if c in incoming_df.columns
    ]

    if null_conditions:
        any_null_expr = reduce(or_, null_conditions)
        invalid_null_df = incoming_df.filter(any_null_expr)
        valid_df = incoming_df.filter(~any_null_expr)

        null_count = invalid_null_df.count()
        if null_count > 0:
            quarantine_path = f"{quarantine_base_path}/{dataset_name}/null_violations/"
            invalid_null_df.write.mode("append").parquet(quarantine_path)

            msg = (
                f"Job: {job_config['job_name']}\n"
                f"Dataset: {dataset_name}\n"
                f"File: {s3_file_path}\n"
                f"Issue: {null_count} rows contain NULLs in non-nullable columns {non_nullable_cols}.\n"
                f"Quarantine Path: {quarantine_path}"
            )
            send_sns_alert(
                subject=f"NULL Violations: {dataset_name}",
                message=msg,
                job_config=job_config,
            )
            send_email_to_stakeholders(
                subject=f"[ACTION REQUIRED] NULL Violations in {target_table}",
                body=msg,
                recipients=stakeholders,
                job_config=job_config,
            )
    else:
        valid_df = incoming_df

    # 8. Check for duplicates; omit them from main DataFrame and send SNS alert
    dup_keys_df = (
        valid_df.groupBy(primary_keys)
        .count()
        .filter(F.col("count") > 1)
        .select(primary_keys)
    )

    duplicates_df = valid_df.join(dup_keys_df, on=primary_keys, how="inner")
    dup_count = duplicates_df.count()

    if dup_count > 0:
        clean_df = valid_df.join(dup_keys_df, on=primary_keys, how="left_anti")
        dup_path = f"{quarantine_base_path}/{dataset_name}/duplicates/"
        duplicates_df.write.mode("append").parquet(dup_path)

        send_sns_alert(
            subject=f"Duplicate Records: {dataset_name}",
            message=(
                f"Job: {job_config['job_name']}\n"
                f"Dataset: {dataset_name}\n"
                f"File: {s3_file_path}\n"
                f"Omitted {dup_count} duplicate rows on keys {primary_keys}.\n"
                f"Quarantine Path: {dup_path}"
            ),
            job_config=job_config,
        )
    else:
        clean_df = valid_df

    # 9. Reorder columns to match the updated Iceberg table schema and append
    final_target_cols = spark.table(target_table).columns
    clean_df = clean_df.select(*final_target_cols)

    clean_df.writeTo(target_table).append()

    print(f"[{dataset_name}] Done. Loaded {clean_df.count()} clean records into {target_table}.")


if __name__ == "__main__":
    # Centralized Job Configuration
    job_config = {
        "job_name": "Iceberg_Dynamic_Ingestion_Pipeline",
        "aws_region": "us-east-1",
        "sns_topic_arn": "arn:aws:sns:us-east-1:123456789012:data-pipeline-alerts",
        "registry_table": "glue_catalog.config_db.master_registry",
        "quarantine_base_path": "s3a://your-bucket/quarantine",
        "email_sender": "data-pipeline@company.com",
        "smtp_server": "smtp.company.com",
        "smtp_port": 587,
        "incoming_files": [
            "s3a://your-bucket/incoming/orders_20261230.parquet",
            "s3a://your-bucket/incoming/customers_20261230.parquet",
        ],
    }

    spark = (
        SparkSession.builder
        .appName(job_config["job_name"])
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .getOrCreate()
    )

    for file_path in job_config["incoming_files"]:
        process_file(spark, file_path, job_config)

    spark.stop()