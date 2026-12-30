-- Azure Databricks Unity Catalog; new namespace to avoid overwriting V1.
-- Replace coredevv.metadata_v2 consistently for each environment.
CREATE SCHEMA IF NOT EXISTS coredevv.metadata_v2;
CREATE TABLE IF NOT EXISTS coredevv.metadata_v2.registry_acl (
  actor_id STRING NOT NULL, team_id STRING NOT NULL, role STRING NOT NULL, enabled BOOLEAN NOT NULL
) USING DELTA COMMENT 'Team-scoped AUTHOR, APPROVER, VIEWER. platform team owns types and resource registration';

CREATE TABLE IF NOT EXISTS coredevv.metadata_v2.registry_version (
  version_id STRING NOT NULL COMMENT 'Immutable UUID; never use MAX or latest when running a pipeline',
  object_id STRING NOT NULL COMMENT 'team:kind:object_name; stable across settings versions',
  team_id STRING NOT NULL,
  kind STRING NOT NULL COMMENT 'SOURCE_TYPE DESTINATION_TYPE RULE_TYPE RESOURCE SOURCE DESTINATION SCHEMA FRESHNESS RULE PIPELINE',
  object_name STRING NOT NULL,
  parent_version_id STRING COMMENT 'Exact prior approved version, optional on initial registration',
  payload_json STRING NOT NULL COMMENT 'Immutable configuration content; never updated',
  payload_hash STRING NOT NULL COMMENT 'SHA-256 of canonical JSON',
  compiled_json STRING COMMENT 'Frozen transitive dependency snapshot for PIPELINE only',
  compiled_hash STRING COMMENT 'SHA-256 of compiled snapshot',
  status STRING NOT NULL COMMENT 'PENDING transitions once to APPROVED or REJECTED',
  submitted_by STRING NOT NULL,
  submitted_at STRING NOT NULL,
  submit_reason STRING NOT NULL,
  decided_by STRING,
  decided_at STRING,
  decision_reason STRING
) USING DELTA
TBLPROPERTIES ('delta.isolationLevel'='Serializable')
COMMENT 'One row per setting version. Only decision fields may change after submission.';
ALTER TABLE coredevv.metadata_v2.registry_version SET TBLPROPERTIES ('delta.isolationLevel'='Serializable');

-- Duplicates are excluded, not arbitrarily resolved. Only trusted control app writes this table.
CREATE OR REPLACE VIEW coredevv.metadata_v2.approved_setting_version AS
WITH checked AS (
 SELECT *,count(*) OVER(PARTITION BY version_id) AS version_count
 FROM coredevv.metadata_v2.registry_version
)
SELECT version_id,object_id,team_id,kind,object_name,parent_version_id,
       payload_json,payload_hash,compiled_json,compiled_hash,submitted_at,decided_at
FROM checked
WHERE version_count=1 AND status='APPROVED' AND decided_by IS NOT NULL AND decided_by<>submitted_by
  AND payload_hash=sha2(payload_json,256) AND decided_at IS NOT NULL;

CREATE OR REPLACE VIEW coredevv.metadata_v2.source_type_registry AS
SELECT * FROM coredevv.metadata_v2.approved_setting_version WHERE kind='SOURCE_TYPE';
CREATE OR REPLACE VIEW coredevv.metadata_v2.destination_type_registry AS
SELECT * FROM coredevv.metadata_v2.approved_setting_version WHERE kind='DESTINATION_TYPE';
CREATE OR REPLACE VIEW coredevv.metadata_v2.rule_type_registry AS
SELECT * FROM coredevv.metadata_v2.approved_setting_version WHERE kind='RULE_TYPE';
CREATE OR REPLACE VIEW coredevv.metadata_v2.source_registry AS
SELECT version_id,object_id,team_id,object_name,parent_version_id,
       get_json_object(payload_json,'$.type_version_id') AS source_type_version_id,
       get_json_object(payload_json,'$.resource_version_id') AS resource_version_id,
       get_json_object(payload_json,'$.dataset') AS dataset_alias,payload_json,payload_hash,decided_at
FROM coredevv.metadata_v2.approved_setting_version WHERE kind='SOURCE';
CREATE OR REPLACE VIEW coredevv.metadata_v2.destination_registry AS
SELECT version_id,object_id,team_id,object_name,parent_version_id,
       get_json_object(payload_json,'$.type_version_id') AS destination_type_version_id,
       get_json_object(payload_json,'$.resource_version_id') AS resource_version_id,
       get_json_object(payload_json,'$.dataset') AS dataset_alias,payload_json,payload_hash,decided_at
FROM coredevv.metadata_v2.approved_setting_version WHERE kind='DESTINATION';
CREATE OR REPLACE VIEW coredevv.metadata_v2.schema_registry AS
SELECT * FROM coredevv.metadata_v2.approved_setting_version WHERE kind='SCHEMA';
CREATE OR REPLACE VIEW coredevv.metadata_v2.freshness_registry AS
SELECT version_id,object_id,team_id,object_name,parent_version_id,
       get_json_object(payload_json,'$.event_time_column') AS event_time_column,
       try_cast(get_json_object(payload_json,'$.max_lag_minutes') AS INT) AS max_lag_minutes,
       try_cast(get_json_object(payload_json,'$.sla_minutes') AS INT) AS sla_minutes,
       payload_json,payload_hash,decided_at
FROM coredevv.metadata_v2.approved_setting_version WHERE kind='FRESHNESS';
CREATE OR REPLACE VIEW coredevv.metadata_v2.dq_rule_registry AS
SELECT version_id,object_id,team_id,object_name,parent_version_id,
       get_json_object(payload_json,'$.type_version_id') AS rule_type_version_id,
       get_json_object(payload_json,'$.severity') AS severity,
       try_cast(get_json_object(payload_json,'$.max_failure_pct') AS DOUBLE) AS max_failure_pct,
       payload_json,payload_hash,decided_at
FROM coredevv.metadata_v2.approved_setting_version WHERE kind='RULE';
CREATE OR REPLACE VIEW coredevv.metadata_v2.pipeline_registry AS
SELECT * FROM coredevv.metadata_v2.approved_setting_version WHERE kind='PIPELINE';

-- Consume only by exact version_id; do not pick the most recently approved row.
CREATE OR REPLACE VIEW coredevv.metadata_v2.pipeline_release AS
SELECT version_id AS pipeline_version_id,object_id AS pipeline_id,team_id,
       compiled_json AS snapshot_json,compiled_hash AS snapshot_hash,decided_at AS approved_at
FROM coredevv.metadata_v2.approved_setting_version
WHERE kind='PIPELINE' AND compiled_json IS NOT NULL AND compiled_hash=sha2(compiled_json,256)
  AND get_json_object(payload_json,'$.enabled')='true';

-- Each run (including recovery) records a fixed approved release. The initial run ID must
-- be assigned by orchestration before processing and used across retries of the same logical run.
CREATE TABLE IF NOT EXISTS coredevv.metadata_v2.pipeline_run_pin (
  run_id STRING NOT NULL,pipeline_id STRING NOT NULL,pipeline_version_id STRING NOT NULL,
  snapshot_hash STRING NOT NULL,runtime_bundle STRING NOT NULL,pinned_at TIMESTAMP NOT NULL
) USING DELTA TBLPROPERTIES ('delta.isolationLevel'='Serializable');
CREATE TABLE IF NOT EXISTS coredevv.metadata_v2.pipeline_checkpoint (
  pipeline_id STRING NOT NULL,pipeline_version_id STRING NOT NULL,watermark TIMESTAMP,
  source_cursor STRING,last_success_run_id STRING,updated_at TIMESTAMP NOT NULL
) USING DELTA COMMENT 'Version-specific runtime state; migration requires explicit operational action';
CREATE TABLE IF NOT EXISTS coredevv.metadata_v2.pipeline_run_result (
  run_id STRING NOT NULL,pipeline_version_id STRING NOT NULL,started_at TIMESTAMP NOT NULL,
  ended_at TIMESTAMP,status STRING NOT NULL,rows_read BIGINT,rows_written BIGINT,error_code STRING
) USING DELTA;
CREATE TABLE IF NOT EXISTS coredevv.metadata_v2.dq_run_result (
  run_id STRING NOT NULL,pipeline_version_id STRING NOT NULL,rule_version_id STRING NOT NULL,
  evaluated_at TIMESTAMP NOT NULL,evaluated_rows BIGINT,failed_rows BIGINT,failure_pct DOUBLE,
  threshold_pct DOUBLE,severity STRING,status STRING NOT NULL
) USING DELTA;
CREATE TABLE IF NOT EXISTS coredevv.metadata_v2.freshness_run_result (
  run_id STRING NOT NULL,pipeline_version_id STRING NOT NULL,freshness_version_id STRING NOT NULL,
  evaluated_at TIMESTAMP NOT NULL,latest_event_time TIMESTAMP,lag_minutes DOUBLE,target_minutes INT,
  status STRING NOT NULL
) USING DELTA;

-- Audit view preserves submission and decision events. No config payloads in ordinary audit output.
CREATE OR REPLACE VIEW coredevv.metadata_v2.registry_audit AS
SELECT version_id,object_id,parent_version_id,kind,team_id,
       'SUBMIT' AS action,submitted_by AS actor_id,submitted_at AS event_time,submit_reason AS reason,payload_hash
FROM coredevv.metadata_v2.registry_version
UNION ALL
SELECT version_id,object_id,parent_version_id,kind,team_id,status AS action,
       decided_by AS actor_id,decided_at AS event_time,decision_reason AS reason,payload_hash
FROM coredevv.metadata_v2.registry_version WHERE status IN ('APPROVED','REJECTED');

-- Alert on any rows.
-- SELECT version_id,count(*) FROM coredevv.metadata_v2.registry_version GROUP BY version_id HAVING count(*)>1;
-- SELECT run_id,count(*) FROM coredevv.metadata_v2.pipeline_run_pin GROUP BY run_id HAVING count(*)>1;
-- SELECT * FROM coredevv.metadata_v2.registry_version WHERE payload_hash<>sha2(payload_json,256) OR
--   (kind='PIPELINE' AND (compiled_json IS NULL OR compiled_hash<>sha2(compiled_json,256))) OR
--   (status IN ('APPROVED','REJECTED') AND (decided_by IS NULL OR decided_by=submitted_by OR decided_at IS NULL));
