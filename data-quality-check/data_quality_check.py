import json
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from functools import reduce
from operator import or_

import boto3
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, _parse_datatype_string


# ------------------------------------------------------------------------------
# Helper Functions: Registry Parsing, Casting & Alerting
# ------------------------------------------------------------------------------
def load_approved_pipelines(spark: SparkSession, registry_table: str, job_config: dict) -> list:
    """
    Reads the versioned master registry table and returns a list of configs
    for the latest APPROVED PIPELINE per object_id, including each table's
    dedicated Iceberg output path.
    """
    registry_df = spark.table(registry_table)

    window_spec = Window.partitionBy("object_id").orderBy(F.col("decided_at").desc())

    latest_pipelines = (
        registry_df
        .filter((F.col("kind") == "PIPELINE") & (F.col("status") == "APPROVED"))
        .withColumn("rn", F.row_number().over(window_spec))
        .filter(F.col("rn") == 1)
        .select("team_id", "object_id", "object_name", "compiled_json")
        .collect()
    )

    output_bucket = job_config["output_s3_bucket"]
    output_prefix = job_config["output_s3_prefix"].strip("/")

    pipeline_configs = []
    for row in latest_pipelines:
        compiled = json.loads(row["compiled_json"])
        pipeline_meta = compiled["pipeline"]
        deps = {d["kind"]: d["payload"] for d in compiled["dependencies"]}

        source_payload = deps.get("SOURCE", {})
        schema_payload = deps.get("SCHEMA", {})
        dest_payload = deps.get("DESTINATION", {})

        dataset_name = source_payload.get("dataset") or dest_payload.get("dataset")
        team_id = row["team_id"]

        # Use explicit output_path from DESTINATION parameters if provided;
        # otherwise build a dedicated S3 Iceberg location per table.
        dest_params = dest_payload.get("parameters", {})
        output_path = dest_params.get(
            "output_path",
            f"s3a://{output_bucket}/{output_prefix}/{team_id}/{dataset_name}/",
        )

        pipeline_configs.append({
            "team_id": team_id,
            "pipeline_name": row["object_name"],
            "dataset_name": dataset_name,
            "target_table": f"glue_catalog.{team_id}_curated.{dataset_name}",
            "output_path": output_path,
            "primary_keys": pipeline_meta.get("business_keys", []),
            "stakeholders": [pipeline_meta["owner_contact"]] if pipeline_meta.get("owner_contact") else [],
            "columns": schema_payload.get("columns", []),
        })

    return pipeline_configs


def build_expected_schema(columns_config: list) -> StructType:
    """Converts registry SCHEMA columns into a PySpark StructType."""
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
    sns_client = boto3.client("sns", region_name=job_config.get("aws_region", "us-east-1"))
    try:
        response = sns_client.publish(
            TopicArn=job_config["sns_topic_arn"],
            Subject=subject[:100],
            Message=message,
        )
        print(f"[SNS ALERT SENT] MessageId: {response['MessageId']} | Subject: {subject}")
    except ClientError as e:
        print(f"[SNS ERROR] Failed to publish alert '{subject}': {e}")


def send_email_to_stakeholders(subject: str, body: str, recipients: list, job_config: dict):
    """Send an email notification via SMTP using settings from job_config."""
    if not recipients:
        return
    msg = MIMEMultipart()
    msg["From"] = job_config["email_sender"]
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    try:
        # Uncomment when SMTP server is configured
        # with smtplib.SMTP(job_config["smtp_server"], job_config.get("smtp_port", 587)) as server:
        #     server.starttls()
        #     server.login(job_config["smtp_user"], job_config["smtp_password"])
        #     server.sendmail(job_config["email_sender"], recipients, msg.as_string())
        print(f"[EMAIL SENT] To: {recipients} | Subject: {subject}\nBody: {body}\n")
    except Exception as e:
        print(f"[EMAIL ERROR] Failed to send email: {e}")


# ------------------------------------------------------------------------------
# Main Pipeline Execution (Per-Table Input & Iceberg Output Paths)
# ------------------------------------------------------------------------------
def process_table(spark: SparkSession, config: dict, job_config: dict):
    dataset_name = config["dataset_name"]
    team_id = config["team_id"]
    target_table = config["target_table"]
    output_path = config["output_path"]
    primary_keys = config["primary_keys"]
    stakeholders = config["stakeholders"]
    quarantine_base_path = job_config["quarantine_base_path"].rstrip("/")

    # 1. Read all incoming files from this table's S3 folder
    raw_bucket = job_config["raw_s3_bucket"]
    raw_prefix = job_config["raw_s3_prefix"].strip("/")
    s3_input_path = f"s3a://{raw_bucket}/{raw_prefix}/{team_id}/{dataset_name}/"

    print(f"Processing table '{dataset_name}' | Input: {s3_input_path} -> Output: {output_path}")

    incoming_df = (
        spark.read
        .option("recursiveFileLookup", "true")
        .parquet(s3_input_path)
    )
    # If your files are CSV instead of Parquet:
    # incoming_df = spark.read.option("header", "true").option("recursiveFileLookup", "true").csv(s3_input_path)

    # 2. Build expected schema & cast incoming DataFrame columns
    expected_schema = build_expected_schema(config["columns"])
    non_nullable_cols = [f.name for f in expected_schema.fields if not f.nullable]
    incoming_df = cast_dataframe_to_schema(incoming_df, expected_schema)

    # 3. Inspect incoming schema (post-cast)
    incoming_cols = {f.name: f for f in incoming_df.schema.fields}
    incoming_col_names = set(incoming_cols.keys())

    # 4. Read schema from existing Iceberg table (or create it at output_path if missing)
    table_exists = spark.catalog.tableExists(target_table)
    if table_exists:
        existing_schema = spark.table(target_table).schema
        existing_col_names = {f.name for f in existing_schema.fields}

        additional_cols = incoming_col_names - existing_col_names
        missing_cols = existing_col_names - incoming_col_names

        if missing_cols:
            send_sns_alert(
                subject=f"[{dataset_name}] Schema Mismatch - Missing Columns",
                message=(
                    f"Job: {job_config['job_name']}\n"
                    f"Table: {dataset_name}\n"
                    f"Input S3 Path: {s3_input_path}\n"
                    f"Missing existing Iceberg columns: {list(missing_cols)}"
                ),
                job_config=job_config,
            )
            for col_name in missing_cols:
                col_type = existing_schema[col_name].dataType
                incoming_df = incoming_df.withColumn(col_name, F.lit(None).cast(col_type))

        # 5. Evolve Iceberg table schema if additional columns are present
        if additional_cols:
            print(f"[{dataset_name}] Adding new columns to {target_table}: {additional_cols}")
            cols_ddl = ", ".join(
                f"`{col_name}` {incoming_cols[col_name].dataType.simpleString()}"
                for col_name in additional_cols
            )
            spark.sql(f"ALTER TABLE {target_table} ADD COLUMNS ({cols_ddl})")
    else:
        print(f"[{dataset_name}] Target table {target_table} does not exist yet; it will be created at {output_path}.")

    # 6 & 7. Validate non-nullable columns; quarantine nulls & notify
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
                f"Table: {dataset_name}\n"
                f"Input S3 Path: {s3_input_path}\n"
                f"Issue: {null_count} rows contain NULLs in non-nullable columns {non_nullable_cols}.\n"
                f"Quarantine Path: {quarantine_path}"
            )
            send_sns_alert(subject=f"NULL Violations: {dataset_name}", message=msg, job_config=job_config)
            send_email_to_stakeholders(
                subject=f"[ACTION REQUIRED] NULL Violations in {target_table}",
                body=msg,
                recipients=stakeholders,
                job_config=job_config,
            )
    else:
        valid_df = incoming_df

    # 8. Check for duplicates across all read files; omit & send SNS alert
    if primary_keys:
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
                    f"Table: {dataset_name}\n"
                    f"Input S3 Path: {s3_input_path}\n"
                    f"Omitted {dup_count} duplicate rows on keys {primary_keys}.\n"
                    f"Quarantine Path: {dup_path}"
                ),
                job_config=job_config,
            )
        else:
            clean_df = valid_df
    else:
        clean_df = valid_df

    # 9. Write clean data to this table's dedicated Iceberg table & S3 output path
    if table_exists:
        final_target_cols = spark.table(target_table).columns
        clean_df = clean_df.select(*final_target_cols)
        clean_df.writeTo(target_table).append()
    else:
        (
            clean_df.writeTo(target_table)
            .using("iceberg")
            .tableProperty("location", output_path)
            .create()
        )

    print(
        f"[{dataset_name}] Done. Loaded {clean_df.count()} clean records "
        f"into {target_table} (Iceberg location: {output_path})."
    )


if __name__ == "__main__":
    job_config = {
        "job_name": "Iceberg_Dynamic_Ingestion_Pipeline",
        "aws_region": "us-east-1",
        "sns_topic_arn": "arn:aws:sns:us-east-1:123456789012:data-pipeline-alerts",
        "registry_table": "glue_catalog.config_db.master_registry",
        "raw_s3_bucket": "your-raw-data-bucket",
        "raw_s3_prefix": "incoming",      # Reads:  s3a://<raw_bucket>/incoming/<team_id>/<dataset_name>/
        "output_s3_bucket": "your-curated-data-bucket",
        "output_s3_prefix": "iceberg",    # Writes: s3a://<output_bucket>/iceberg/<team_id>/<dataset_name>/
        "quarantine_base_path": "s3a://your-raw-data-bucket/quarantine",
        "email_sender": "data-pipeline@company.com",
        "smtp_server": "smtp.company.com",
        "smtp_port": 587,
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

    pipeline_configs = load_approved_pipelines(spark, job_config["registry_table"], job_config)
    for config in pipeline_configs:
        process_table(spark, config, job_config)

    spark.stop()