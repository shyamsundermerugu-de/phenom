# Versioned metadata registry V2 — Azure Databricks / Streamlit

This replaces the **architecture**, not the V1 files. It directly addresses:
1. Separate entries for source, destination, schema, freshness target, DQ rule and pipeline (plus executable type definitions and governed resource profiles).
2. New source/rule types registered as versioned data with a parameter schema and a trusted versioned handler ID. No change to the registry table shape, registration service, or generic dispatcher.
3. Every setting is immutable by content, with explicit versions and history; a pipeline release freezes all selected dependency versions and runtime handler versions. The scheduler must supply an exact approved release ID, never latest.

## Registry logical model

```
Setting object (team:kind:name)
    ├── version UUID a, parent null
    ├── version UUID b, parent a
    └── version UUID c, parent a  (branch is allowed)

SOURCE_TYPE version ─┐
RESOURCE version ────┴─> SOURCE version ────────────┐
DESTINATION_TYPE version + RESOURCE -> DESTINATION  ┤
SCHEMA version ─────────────────────────────────────┤
FRESHNESS version ───────────────────────────────────┤
RULE_TYPE version -> RULE version(s) ────────────────┤
Runtime bundle (version/hash) ───────────────────────┤
                                                     v
                                    PIPELINE version / full frozen snapshot
                                                     |
                            approval (eligible for intentional deployment)
                                                     |
                                 exact pipeline_version_id in Job parameters
                                                     |
                                    run_id -> version ID + snapshot hash pin
```

## Physical model

One generic Delta version table is the authoritative storage. Typed-by-kind views are separate registry entries. This avoids new DDL for new adapter/rule types. It is not seven independent mutable tables.

| Object | Information |
|---|---|
| registry_version | Envelope: object ID, immutable version UUID, parent UUID, kind, payload, SHA-256 hash, status, maker/checker, reason, timestamps; compiled snapshot for pipeline |
| registry_acl | Platform/team-scoped AUTHOR/APPROVER/VIEWER |
| source_type_registry / destination_type_registry / rule_type_registry | Approved handler IDs and closed JSON parameter schemas |
| source_registry / destination_registry | Exact type version, resource profile version, allowed dataset alias, type-specific parameter JSON |
| schema_registry | Ordered column contract, data types, nullability/classification, evolution policy and retention requirement |
| freshness_registry | Event-time field, maximum lag, SLA, UTC |
| dq_rule_registry | Exact rule type version, columns, parameter JSON, severity and threshold |
| pipeline_registry | All approved pipeline versions, not a mutable current config |
| pipeline_release | Full immutable approved enabled snapshot (worker input) |
| registry_audit | Submission and decision history |
| pipeline_run_pin | Run ID -> exact pipeline version and snapshot hash |
| pipeline_checkpoint | Version-specific operational watermark/cursor; not metadata |
| pipeline_run_result, dq_run_result, freshness_run_result | Operational telemetry |

Stable object identity is team:kind:name. Each submitted version has a unique UUID and optional parent pointer. The UUID avoids a race-prone MAX(version)+1 counter. Multiple proposals can branch from the same approved parent; explicit pipeline release selection handles branches. No attempt to identify a "latest" execution configuration. Rejection preserves the rejected payload and reason. No editing or deletion of version payloads by the app. PENDING becomes APPROVED/REJECTED once. A new version changes nothing about already approved versions.

## Extensibility: honest boundary

A type entry is created by platform AUTHOR and approved by an independent platform APPROVER. The type includes a description, exact handler_id such as spark.file@1.0.0, and a bounded closed JSON Schema. The app validates parameter shapes dynamically from it. Register a source type called csv_source, parquet_source or department-specific file type against an existing installed file handler, with different allowed parameters. Register new range/allowed-value rule types using an existing handler. No core model modifications.

For a **genuinely new protocol or algorithm** (Kafka connector, new REST API, custom anomaly rule), registry data alone cannot implement executable behavior. Deploy an reviewed adapter implementing the trusted dispatcher interface, add its version ID to a NEW runtime bundle in runtime_bundles.json, then register and approve the type. The generic dispatcher uses a trusted mapping injected by worker bootstrap, not arbitrary imports or user SQL. Existing bundle IDs and handler IDs must never be reused for different code. Pin the real wheel/container artifact in your job deployment; this reference checks the handler manifest hash, not a cryptographically attested runtime binary.

JSON Schema support is deliberately bounded to closed object schemas with primitive properties/arrays and selected constraints; no external references, arbitrary expressions, code, remote loading, or credentials. A type approver must verify that the schema and semantic constraints match the deployed adapter interface. The runtime adapter must validate any additional handler-specific conditions; e.g. range min <= max, column compatibility, credential access and actual allowed source/target resolution. A new type registered with a different parameter contract for the same handler must remain compatible with that handler.

Resources are independently approved and versioned platform-managed aliases with profile_revision and allowed datasets, not arbitrary paths or connection strings. A trusted resolver must bind the exact resource version/profile revision and dataset alias to an authorized physical object or file location. Never resolve the alias to a moving "latest" profile. Resource credentials remain outside metadata and may rotate; access revocation must be enforced at execution time even for old releases. The app does not provision credentials, UC tags, target objects or connection infrastructure.

## Local Streamlit walkthrough

Python 3.11 or 3.12 recommended. Open extracted metadata_registry_v2 in VS Code.
PowerShell:
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
$env:REGISTRY_MODE="demo"
python -m streamlit run app.py --server.address 127.0.0.1
```
Local demo allows simulated user IDs. Never run demo mode on a shared or public server.
1. Click **Install sample version graph** in sidebar (only demo). It registers & approves a synthetic HR graph using real registry service calls. Contains source types table and CSV, destination type Delta, rule types NOT_NULL/UNIQUE/RANGE, platform-approved resource profiles, source/destination, schema, freshness target, three rule instances and one pipeline release.
2. Select hr.author → Version catalogue → FRESHNESS → copy approved version UUID for hr:FRESHNESS:employees_freshness (60 min).
3. Register version, choose FRESHNESS, team hr, same object name, set parent to copied UUID. Load editor, change max_lag_minutes to 20, reason, submit. Switch hr.approver → Review queue → approve.
4. Open Pipeline releases; old approved pipeline snapshot still contains original freshness version ID and 60-minute target.
5. As hr.author register new PIPELINE version with old pipeline version as parent; replace only freshness_version_id with new approved freshness UUID. Review/approve as hr.approver. Both releases now exist with independently pinned dependencies. Export the new deployment manifest only if ready to upgrade.
6. Register a new type: platform.author → SOURCE_TYPE or RULE_TYPE → select object name → load JSON template, change handler_id only if trusted runtime bundle contains it, define parameter_schema. Submit; platform.approver approves. Reference exact approved type version from new SOURCE or RULE. No core DDL changes.
7. Finance author cannot inspect HR setting versions. HR viewer cannot submit. hr.dual cannot approve its own submission.

Templates under examples/ reference deterministic synthetic UUIDs created by the demo graph. In production create approved versions in dependency order and use actual returned UUIDs. The editor exposes approved dependency UUIDs and allows cloning an approved parent. It is a generic JSON contract editor, intentionally not a bespoke form for every type.

## Azure Databricks deployment

1. This version uses a distinct schema coredevv.metadata_v2. Execute sql/01_registry_v2.sql; edit catalog/schema for each environment. Do not run V2 against V1 tables; migration is explicit, not destructive.
2. Create Databricks App with SQL warehouse resource key sql-warehouse, Can use. Apply sql/02_governance.sql after replacing actor IDs and principal names.
3. Use Databricks Apps authenticated reverse proxy only; user identity comes from X-Forwarded-User. SQL access is OAuth M2M via the App SP. Give humans app access, not registry table MODIFY. Do not grant broad inherited privileges. Roles are admin-managed; platform reviewer can see team versions, but only platform authors/reviewers manage RESOURCE and *_TYPE.
4. Deploy app.py, registry/, runtime_bundles.json, app.yaml, .streamlit/, requirements.txt. Keep the trusted bundle manifest deployment-controlled. The app SP has SELECT on ACL, SELECT/MODIFY on version table.
5. Worker reads only pipeline_release, and writes operational tables under separate SP. A central worker grant reads all team releases. For individual teams, deploy team-filtered approved release views and configure worker helper to use that exact view; restrict data-resource grants separately. The included helper assumes trusted central worker.
6. Validate SQL views, authenticated identity, roles, deployment manifest, exact release load, duplicate and concurrency behavior in dev before promotion.

## Deliberate rollout: never resolve latest

The pipeline release is not a mutable default pointer. Example:
- Job parameter pipeline_version_id = release A (freshness v1, 60 min).
- Approve freshness v2 (20 min). Job still uses release A.
- Submit/approve release B referencing freshness v2. Job still uses release A.
- Authorized deployment operator deliberately changes the Databricks job parameter to release B and pins the corresponding runtime bundle. Subsequent runs use B. An in-flight run already holding A retains A.
- Restart/retry same logical run_id with a different release is rejected by pipeline_run_pin. Rollback is deliberate: set job parameter back to approved release A, after checkpoint compatibility review.
- Approving a disabled new version does not revoke older approved releases. Stop or pause deployed jobs and enforce security revocation through the resource resolver and actual UC privileges. This is intentional: silently invalidating historic releases defeats pinning, but emergency security revocation must override run permission.

The app exports a deployment manifest. It deliberately does not modify job schedules or Job parameters on behalf of reviewers. Use your Azure DevOps/Databricks Asset Bundles promotion process to update the exact version ID, runtime artifact, and run-as identity. This gives deployment a distinct authority from approval.

Example job notebook:
```python
import json
from consumers.pinned_release import pin_run, resolve_source, Dispatch, evaluate_rules
from consumers.builtin_handlers import handler_map

dbutils.widgets.text("pipeline_version_id","")
dbutils.widgets.text("run_id","")  # stable orchestrator-generated logical run ID
dbutils.widgets.text("runtime_bundle","bundle_v1")
with open("runtime_bundles.json") as f:
    bundles = json.load(f)

snapshot = pin_run(
    spark, "coredevv", "metadata_v2",
    dbutils.widgets.get("pipeline_version_id"),
    dbutils.widgets.get("run_id"),
    dbutils.widgets.get("runtime_bundle"),
    bundles,
)
# The actual trusted resolver must be implemented by your platform; it maps the precise
# resource version ID, alias, profile revision, dataset and direction to a permitted physical object.
# It must deny revoked permissions. No latest-profile lookup.
# df = resolve_source(snapshot, Dispatch(handler_map()), your_trusted_resource_resolver, spark)
# results = evaluate_rules(snapshot, df, Dispatch(handler_map()))
# Persist DQ metrics tagged with run_id and exact rule_version_id; stop on ERROR failures.
```

pin_run reads exactly one approved enabled release, verifies compiled snapshot hash and runtime manifest, and MERGEs run pin keyed by run_id; retry with same ID reconciles the version. No other metadata reads are needed inside that job. The snapshot contains source, destination, schema, freshness, rule instances, resource profiles and type definitions. Keep it in job context and pass through tasks; multi-task workflows should propagate the same pipeline_version_id/run_id and re-read exact pinned release if necessary.

## Worker implementation boundary

Included: exact release loading, run pin persistence, hash verification, explicit source dispatch for authorized table/file, example NOT_NULL/UNIQUE/RANGE/ALLOWED_VALUES handler implementations and DQ evaluation tagged by rule version. The app registers destination type delta.table@1.0.0 as a contract; your trusted ingestion engine supplies the actual Delta target write behavior. Actual ingestion writes, source cursor/CDC/delete semantics, schema validation enforcement, freshness evaluation, scheduler, SLA notifications, data masking, retention execution and metrics table writes are integration tasks. Fields such as retry_limit, timeout, retention_days, freshness policy and frequency express approved settings, not proof they were operationally applied. Your deployment process must map settings into jobs/worker policy.

Use one run per pipeline, acquire lock, capture stable input boundary, validate pinned schema and freshness, evaluate DQ, block ERROR failures, stage and commit idempotently, persist run metrics then advance only on success. Checkpoint is keyed by pipeline ID and version; an intentional new release requires explicit carry-forward/migration analysis, especially if key, source, mode or watermark changes. Never initialize a new release by blindly copying a previous watermark. Time-based freshness requires agreed empty-batch and event-time semantics; fail closed on missing/invalid time.

## Tests and production gates
```bash
python -m pip install jsonschema
python -m unittest discover -s tests -v
python -m compileall -q .
```
TEST_RESULTS.txt is actual local SQLite and Python test output. It covers immutable settings, transitive release pinning, new type registration, new handler manifest, role boundaries, approved-only references, idempotency, concurrent decisions, content tampering, bundle drift, cross-team access and unknown handler rejection. Streamlit/SQL connector and live workspace weren't available in the preparation environment. No live deployment, UI render, Delta SQL execution or Spark execution is asserted.

Production hardening:
- Test on actual Delta runtime: concurrent inserts of same version ID, approval races, SQL marker binding, grants and run pin races. Delta uniqueness is not physically enforced; views and exact lookup fail closed on duplicate version IDs, and guarded MERGE with Serializable is used. For database-enforced unique version IDs, insert-only payload privileges and multi-record ACID governance, use a transactional service/database as the source of truth, publishing snapshots to Delta. Do not let other writers modify approved settings.
- Audit history is retained in one version row with immutable content + single decision; app SP and platform owner technically have MODIFY. Export to independently protected audit storage. Hashes detect accidental drift but are not signatures against a privileged writer capable of recalculating them.
- Registry role checks are re-evaluated at writes, but cross-table changes are not a distributed atomic revocation transaction. Enforce urgent access revocations at authenticated ingress, actual UC grants and worker resolver.
- Strictly separate author/reviewer/deployment identities. Validate release manifest and bundle artifact signatures in CI/CD; preserve prior bundles and resource profiles for reproducibility. Restrict production config promotion to authorized operators.
- Test actual schemas, source availability, adapter semantic validation and source/target privileges with trusted checks before approval. Ensure monitored retention doesn't delete versions referenced by any released pipeline or historical run. Keep approved snapshots for replay and audit policy.
- Monitor orphan parents, invalid references, duplicate IDs, hash mismatches, pending age, unsupported bundle, freshness/SLA and checkpoint drift. Register new schema versions instead of altering prior content.
- This reference has no automated migration from V1: map existing source/schema/DQ/ingestion settings into separately approved objects, then create first releases; preserve V1 historical audit and map old records to new IDs.

## Files
app.py (Streamlit editor, catalogue, review, release manifest); registry/model.py (stable envelope and version-kind contracts), registry/service.py (validation, authorization, dependency compilation), registry/store.py (local/Delta repos), registry/demo.py (sample graph), sql/ (Unity Catalog DDL/grants), consumers/ (pin and dispatch), runtime_bundles.json (trusted version manifest), examples/ (all setting kinds), tests/ (local proof).
