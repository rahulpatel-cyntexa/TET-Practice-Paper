# Databricks notebook source
# MAGIC %md
# MAGIC # Audits — event quality gate + run audit
# MAGIC
# MAGIC Before gold runs, this notebook checks the event delivery: when unreadable and rejected events **together exceed 2% of the events in the delivery**, the run is STOPPED — this task fails, so gold never runs — and the failed result is logged. Every run (job or interactive) appends its **delivery number**, **trusted silver row counts** and the **quality-check result** (with the job run id) to `audit.job_run_audit`.
# MAGIC
# MAGIC **Job task parameters:** `catalog = {{job.parameters.catalog}}`, `event_delivery_number = {{job.parameters.event_delivery_number}}`, `job_id = {{job.id}}`, `job_run_id = {{job.run_id}}`, `job_name = {{job.name}}` (Jobs resolves the `{{...}}` dynamic values at run time).

# COMMAND ----------

# ── Parameters ──────────────────────────────────────────────────────────
dbutils.widgets.text("catalog", "sarathi_cat")

# The event delivery this run processes (job parameter) — stored on every
# audit row and reported with the quality check.
dbutils.widgets.text("event_delivery_number", "1")

# Job context — configure as task parameters when this notebook runs in a job
# (Jobs resolves the {{...}} dynamic values at run time):
#     catalog               = {{job.parameters.catalog}}
#     event_delivery_number = {{job.parameters.event_delivery_number}}
#     job_id     = {{job.id}}
#     job_run_id = {{job.run_id}}
#     job_name   = {{job.name}}
# Empty when run interactively → the entry is logged as 'interactive'.
dbutils.widgets.text("job_id", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("job_name", "")

CAT           = dbutils.widgets.get("catalog")
DELIVERY      = dbutils.widgets.get("event_delivery_number").strip()
SILVER_SCHEMA = f"{CAT}.silver"
BRONZE_SCHEMA = f"{CAT}.bronze"
AUDIT_SCHEMA  = f"{CAT}.audit"

# trusted (business) silver tables audited on every run —
# quarantine_* tables are deliberately excluded
TRUSTED_SILVER_TABLES = ["hubs", "customers", "vehicles", "rate_cards",
                         "shipments", "shipment_events", "drivers", "invoices"]

print(f"catalog={CAT} | delivery={DELIVERY or '-'} | audit schema={AUDIT_SCHEMA} "
      f"| trusted tables: {len(TRUSTED_SILVER_TABLES)}")

# COMMAND ----------

# ── One-time setup (idempotent) ──────────────────────────────────────────
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {AUDIT_SCHEMA} "
          "COMMENT 'Run-level audit log for the Sarathi project'")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_SCHEMA}.job_run_audit (
    audited_at            TIMESTAMP COMMENT 'when this audit entry was written — shared by all rows of one run',
    event_delivery_number STRING    COMMENT 'event delivery this run processed (job parameter)',
    catalog               STRING    COMMENT 'project catalog',
    schema_name           STRING    COMMENT 'schema audited (silver)',
    table_name            STRING    COMMENT 'trusted silver table',
    row_count             BIGINT    COMMENT 'row count at audit time',
    quality_check         STRING    COMMENT 'passed | failed — unreadable + rejected events vs the 2% threshold',
    events_in_delivery    BIGINT    COMMENT 'events in the delivery (bronze.shipment_events)',
    unreadable_events     BIGINT    COMMENT 'quarantined events with unreadable lines',
    rejected_events       BIGINT    COMMENT 'other quarantined (rejected) events',
    rejected_events_pct   DOUBLE    COMMENT '100 * (unreadable + rejected) / events_in_delivery',
    job_id                STRING    COMMENT 'job id when run from a job (NULL when interactive)',
    job_run_id            STRING    COMMENT 'job run id — ties all rows of one audit entry together',
    job_name              STRING    COMMENT 'job name when run from a job',
    run_context           STRING    COMMENT 'job | interactive'
) COMMENT 'Append-only audit: per run — delivery number, trusted silver row counts, quality-check result'
""")

print(f"✅ schema {AUDIT_SCHEMA} + table {AUDIT_SCHEMA}.job_run_audit ready")

# COMMAND ----------

# ── Quality check: unreadable + rejected events vs 2% of the delivery ────
QUALITY_THRESHOLD_PCT = 2.0   # stop the run when exceeded

# events in the delivery: all events ingested from the events source —
# silver is a deterministic full rebuild, so the quarantine table covers
# exactly the events of this delivery
events_total = spark.table(f"{BRONZE_SCHEMA}.shipment_events").count()

q = spark.sql(f"""
    SELECT SUM(CASE WHEN quarantine_reason LIKE '%unreadable_event_line%' THEN 1 ELSE 0 END) AS unreadable,
           SUM(CASE WHEN quarantine_reason NOT LIKE '%unreadable_event_line%' THEN 1 ELSE 0 END) AS rejected
    FROM {SILVER_SCHEMA}.quarantine_shipment_events
""").first()
unreadable = q["unreadable"] or 0
rejected   = q["rejected"] or 0

bad_events    = unreadable + rejected
rejected_pct  = round(100.0 * bad_events / events_total, 2) if events_total else 0.0
QUALITY_CHECK = "failed" if rejected_pct > QUALITY_THRESHOLD_PCT else "passed"

print(f"events in delivery: {events_total}")
print(f"unreadable events:  {unreadable}")
print(f"rejected events:    {rejected}")
print(f"together: {bad_events} ({rejected_pct}%) vs threshold {QUALITY_THRESHOLD_PCT}%")
print(f"quality check: {QUALITY_CHECK.upper()}")

# COMMAND ----------

# ── Run the audit: delivery number + row counts + check result ──────────
job_id     = dbutils.widgets.get("job_id").strip()
job_run_id = dbutils.widgets.get("job_run_id").strip()
job_name   = dbutils.widgets.get("job_name").strip()

run_is_job  = job_run_id != ""
run_context = "job" if run_is_job else "interactive"

# Idempotent per job run: if this job run already logged its entry (e.g. the
# task was repaired and re-run), the INSERT is skipped — every job run appears
# exactly once in the log. Interactive runs always append a new entry.
guard = ""
if run_is_job:
    guard = (f"WHERE NOT EXISTS (SELECT 1 FROM {AUDIT_SCHEMA}.job_run_audit a"
             f" WHERE a.job_run_id = '{job_run_id}')")

# run-level literals (NULL when not applicable)
n           = "CAST(NULL AS STRING)"
lit         = lambda v: f"'{v}'"
delivery_l  = lit(DELIVERY) if DELIVERY else n
job_id_l    = lit(job_id) if run_is_job else n
job_run_l   = lit(job_run_id) if run_is_job else n
job_name_l  = lit(job_name) if run_is_job else n

selects = " UNION ALL ".join(f"""
    SELECT current_timestamp()                         AS audited_at,
           {delivery_l}                                AS event_delivery_number,
           '{CAT}'                                     AS catalog,
           'silver'                                    AS schema_name,
           '{t}'                                       AS table_name,
           (SELECT COUNT(*) FROM {SILVER_SCHEMA}.{t})  AS row_count,
           '{QUALITY_CHECK}'                           AS quality_check,
           {events_total}                              AS events_in_delivery,
           {unreadable}                                AS unreadable_events,
           {rejected}                                  AS rejected_events,
           {rejected_pct}                              AS rejected_events_pct,
           {job_id_l}                                  AS job_id,
           {job_run_l}                                 AS job_run_id,
           {job_name_l}                                AS job_name,
           '{run_context}'                             AS run_context""" for t in TRUSTED_SILVER_TABLES)

spark.sql(f"INSERT INTO {AUDIT_SCHEMA}.job_run_audit "
          f"SELECT * FROM ({selects}) {guard}")

# show what this run just logged
from pyspark.sql import functions as F

log = spark.table(f"{AUDIT_SCHEMA}.job_run_audit")
if run_is_job:
    entry = log.filter(F.col("job_run_id") == job_run_id)
else:
    last_ts = log.agg(F.max("audited_at")).first()[0]
    entry = log.filter(F.col("audited_at") == last_ts)

print(f"audit entry: {entry.count()} table rows logged | context={run_context} "
      f"| delivery={DELIVERY or '-'} | check={QUALITY_CHECK} | job_run_id={job_run_id or None}")
display(entry.orderBy("table_name"))

# COMMAND ----------

# ── Stop the run when the quality check failed ───────────────────────────
# raising here fails this task → the job run stops and gold never runs;
# the failed result is already recorded in the audit table above.
if QUALITY_CHECK == "failed":
    raise RuntimeError(
        f"Quality check FAILED — stopping the run before gold: "
        f"{bad_events} of {events_total} events in delivery "
        f"'{DELIVERY or '-'}' ({rejected_pct}%) are unreadable or rejected, "
        f"together exceeding the {QUALITY_THRESHOLD_PCT}% threshold.")

print("✅ quality check passed — continuing to gold")

# COMMAND ----------

# ── Audit history ───────────────────────────────────────────────────────
print("── last 10 audit entries ──")
spark.sql(f"""
    SELECT COALESCE(job_run_id, '-')            AS job_run_id,
           COALESCE(job_name, '-')              AS job_name,
           COALESCE(event_delivery_number, '-') AS delivery,
           quality_check,
           run_context,
           audited_at,
           COUNT(*)                            AS tables_logged,
           SUM(row_count)                      AS total_rows,
           MAX(rejected_events_pct)            AS rejected_pct
    FROM {AUDIT_SCHEMA}.job_run_audit
    GROUP BY job_run_id, job_name, event_delivery_number, quality_check, run_context, audited_at
    ORDER BY audited_at DESC
    LIMIT 10
""").show(truncate=False)

print("── per-table change vs previous audit entry ──")
spark.sql(f"""
    WITH ranked AS (
        SELECT table_name, row_count, audited_at,
               ROW_NUMBER() OVER (PARTITION BY table_name ORDER BY audited_at DESC) AS rn
        FROM {AUDIT_SCHEMA}.job_run_audit)
    SELECT table_name,
           MAX(CASE WHEN rn = 1 THEN row_count END) AS current_count,
           MAX(CASE WHEN rn = 2 THEN row_count END) AS previous_count,
           MAX(CASE WHEN rn = 1 THEN row_count END)
             - MAX(CASE WHEN rn = 2 THEN row_count END) AS delta
    FROM ranked
    WHERE rn <= 2
    GROUP BY table_name
    ORDER BY table_name
""").show(truncate=False)