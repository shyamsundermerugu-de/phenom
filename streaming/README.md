# Kafka/MSK streaming pipeline

The streaming implementation provides two ingestion paths:

1. **Scala/Spark Structured Streaming** reads MSK/Kafka, adds `_schema` and `_table`, and writes JSON to S3.
2. **Lambda** receives S3 staging objects or direct MSK event records, validates rows against centralized metadata, creates or alters Redshift tables, and loads data.

The direct MSK path loads through the Redshift Data API. The Spark path loads with a Redshift `COPY` from S3.

## Deploy Lambda

```bash
sam build --template-file streaming/template.yaml
sam deploy --guided \
  --parameter-overrides \
  MskClusterArn=arn:aws:kafka:... \
  KafkaTopic=employee \
  TopicTableMap='{"employee":"employee"}' \
  RedshiftDatabase=analytics \
  RedshiftSecretArn=arn:aws:secretsmanager:... \
  RedshiftIamRole=arn:aws:iam::...:role/RedshiftCopyRole \
  MskSubnetIds=subnet-1,subnet-2 \
  MskSecurityGroupIds=sg-1
```

## Build and run Spark

```bash
cd streaming/spark
mvn clean package
```

Set `bootstrap.servers`, `topic`, `staging.bucket`, `target.schema`,
and `target.table` in `src/main/resources/application.properties`.

Submit the shaded JAR to EMR on EC2 or EMR Serverless with the Spark Kafka package:

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --class com.phenom.MskToS3Job \
  msk-to-s3-spark-1.0.0.jar
```

## Centralized metadata

The Lambda loader reads:

- `{METADATA_SCHEMA}.etl_table_metadata`
- `{METADATA_SCHEMA}.etl_column_metadata`

Registry rows determine target columns and Redshift types. The loader creates
missing tables and adds missing columns before validation and loading.

For direct Kafka/MSK ingestion, set `TOPIC_TABLE_MAP` to map topic names to Redshift
table names. Records must be JSON objects.

## Employee sample

The sample topic is `employee`. Send a valid record:

```bash
python streaming/sample/produce_employee.py \
  --bootstrap-servers localhost:9092 \
  --topic employee
```

Valid JSON emitted by the producer:

```json
{"employee_id":1001,"name":"Ada Lovelace","department":"Engineering","email":"ada@example.com","active":true}
```

The Spark application adds `_schema=public` and `_table=employee`, writes it
to S3, and invokes the Lambda for metadata lookup, schema validation, table
creation, and Redshift loading.
