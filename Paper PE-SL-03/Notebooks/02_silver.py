# Databricks notebook source
# MAGIC %md
# MAGIC

# COMMAND ----------

# DBTITLE 1,Silver layer
# MAGIC %md
# MAGIC # Paper PE-SL-03 — Silver Layer (Independent Tables)
# MAGIC
# MAGIC Cleans the independent bronze tables (`hubs`, `customers`, `vehicles`) plus `rate_cards` (validated against customers, with weight-band / effective-window / overlap checks), builds `shipments` with FK validation against silver `customers` and `hubs`, builds `shipment_events` (one row per event, IST timestamps, validated against the trusted shipments table), and assembles the `drivers` dimension — full history (SCD-2) for hub/vehicle/employment type from the master + change files, with phone as an overwrite attribute, and validates `invoices` against the trusted shipments (including the billed-to customer cross-check). For each table: standardization (trim, case, typed dates/timestamps), null + join validation, deduplication keeping the latest row, and a `quarantine_<table>` table capturing every dropped record with a reason. Silver carries clean business columns only — bronze meta columns are dropped. Idempotent: silver tables are deterministic rebuilds of the current bronze state.

# COMMAND ----------

# DBTITLE 1,Parameters
# ── Silver parameters (widget-driven, same as 00_setup / 01_bronze) ─────
dbutils.widgets.text("catalog", "sarathi_cat", "Catalog name")
CATALOG = dbutils.widgets.get("catalog")

BRONZE_SCHEMA = f"{CATALOG}.bronze"
SILVER_SCHEMA = f"{CATALOG}.silver"

# Tables built by the GENERIC pattern below (no FK joins needed):
#   pk        : primary id — must never be null
#   required  : business columns that must never be null (e.g. name)
#   dates     : columns standardized to DATE (quarantined if unparseable)
#   upper     : code/categorical columns normalized to UPPER case for clean joins
#   title     : columns normalized to Title case (service_level → 'Express')
#   positive  : numeric columns that must be > 0 when present
# rate_cards is NOT here — it needs a customer FK join plus weight-band /
# effective-window / overlap checks, so it gets its own dedicated cell
# (like shipments and invoices).
SILVER_TABLES = {
    "hubs": {
        "pk": "hub_code",
        "required": ["hub_name", "city", "state", "region", "hub_type"],
        "dates": [],
        "upper": ["hub_code", "region", "hub_type"],
    },
    "customers": {
        "pk": "customer_id",
        "required": ["customer_name", "industry", "billing_email"],
        "dates": [],
        "upper": ["industry"],
    },
    "vehicles": {
        "pk": "vehicle_id",
        "required": ["reg_no", "vehicle_type"],
        "dates": [],
        "upper": ["reg_no", "vehicle_type"],
        "positive": ["capacity_kg"],
    },
}

# Silver carries clean business columns only — these bronze meta columns
# stay in bronze (and quarantine tables) for lineage but are DROPPED from silver.
META_COLUMNS = ["source_file_name", "source_file_path", "_ingested_at"]

# Allowed service levels (spec: Express / Standard / Economy) — canonical
# Title-case form used by BOTH shipments and rate_cards.
SERVICE_LEVELS = ["Express", "Standard", "Economy"]

# Raw timestamps are parsed as UTC instants, then stored in Indian Standard
# Time — used by BOTH shipments (booked_at / promised_by) and events
# (event_ts) so every gold comparison sits on ONE consistent time basis.
IST = "Asia/Kolkata"

print(f"Silver schema : {SILVER_SCHEMA}")
print(f"Building      : {list(SILVER_TABLES)} + ['rate_cards', 'shipments', 'shipment_events', 'drivers', 'invoices']")

# COMMAND ----------

# DBTITLE 1,Standardize, validate, dedup → silver + quarantine
from pyspark.sql import functions as F, Window

# ── Standardize → validate → dedup → silver + quarantine (independent) ─
# Idempotent: every silver/quarantine table is a CREATE OR REPLACE rebuild
# of the current bronze state — re-runs always converge to the same result.
# Silver output = clean business columns only: bronze meta columns
# (source_file_name / source_file_path / _ingested_at) are dropped.

def build_silver_table(table_name, cfg):
    pk         = cfg["pk"]
    required   = cfg["required"]
    date_cols  = cfg.get("dates", [])
    upper_cols = cfg.get("upper", [])
    title_cols = cfg.get("title", [])
    positive_cols = cfg.get("positive", [])

    bronze_df = spark.table(f"{BRONZE_SCHEMA}.{table_name}")

    # 1) Standardization ---------------------------------------------------
    #    * trim whitespace on every string column
    #    * UPPER case on code/categorical columns (consistent join keys)
    #    * Title case on values like service_level ('Express' / 'Standard' / 'Economy')
    #    * cast date columns to DATE, keeping the raw value for validation
    std = bronze_df
    for col, dtype in bronze_df.dtypes:
        if dtype == "string":
            std = std.withColumn(col, F.trim(F.col(col)))
    for col in upper_cols:
        std = std.withColumn(col, F.upper(F.col(col)))
    for col in title_cols:
        std = std.withColumn(col, F.initcap(F.lower(F.col(col))))
    for col in date_cols:
        std = (std.withColumn(f"__raw_{col}", F.col(col))
                  .withColumn(col, F.to_date(F.col(col))))

    # 2) Deduplication: one row per pk, keep the LATEST ingested record ----
    #    (meta columns order the dedup, then get dropped from the output)
    w = Window.partitionBy(pk).orderBy(F.col("_ingested_at").desc(),
                                      F.col("source_file_name").desc())
    ranked = std.withColumn("__rn", F.row_number().over(w))
    latest     = ranked.filter(F.col("__rn") == 1)
    superseded = ranked.filter(F.col("__rn") > 1)

    # 3) Validation checks → reasons ---------------------------------------
    checks = [(F.col(pk).isNull(), f"null_{pk}")]
    checks += [(F.col(c).isNull(), f"null_{c}") for c in required]
    checks += [(F.col(f"__raw_{c}").isNotNull() & F.col(c).isNull(), f"invalid_date_{c}")
               for c in date_cols]
    checks += [(F.col(c).isNotNull() & (F.col(c) <= 0), f"non_positive_{c}")
               for c in positive_cols]

    fail_any, reasons = None, []
    for cond, reason in checks:
        reasons.append(F.when(cond, F.lit(reason)))
        fail_any = cond if fail_any is None else (fail_any | cond)

    valid_rows   = latest.filter(~fail_any)
    invalid_rows = (latest.filter(fail_any)
                    .withColumn("quarantine_reason", F.concat_ws("; ", *reasons)))
    dup_rows = superseded.withColumn("quarantine_reason", F.lit("duplicate_superseded_by_newer_row"))

    helper_cols = ["__rn"] + [f"__raw_{c}" for c in date_cols]
    quarantined = (invalid_rows.unionByName(dup_rows)
                   .drop(*helper_cols, *META_COLUMNS))

    # 4) Write silver + quarantine (deterministic rebuild ⇒ idempotent) ----
    valid_rows.drop(*helper_cols, *META_COLUMNS) \
             .createOrReplaceTempView(f"_valid_{table_name}")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {SILVER_SCHEMA}.{table_name}
        AS SELECT * FROM _valid_{table_name}
    """)

    quarantined.createOrReplaceTempView(f"_quar_{table_name}")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {SILVER_SCHEMA}.quarantine_{table_name}
        AS SELECT *, current_timestamp() AS quarantined_at FROM _quar_{table_name}
    """)

    n_ok  = spark.table(f"{SILVER_SCHEMA}.{table_name}").count()
    n_q   = spark.table(f"{SILVER_SCHEMA}.quarantine_{table_name}").count()
    n_dup = dup_rows.count()
    print(f"✅ {table_name:12s} → silver: {n_ok:,} | quarantine: {n_q:,} (duplicates: {n_dup:,})")


for table_name, cfg in SILVER_TABLES.items():
    build_silver_table(table_name, cfg)

print("\n✅ Silver build complete for all independent tables")

# COMMAND ----------

# DBTITLE 1,Rate cards: standardize, FK-validate → silver + quarantine
# ── Rate cards: silver build (customer FK + band/window validation) ────
# One row per rate card. Standardization: trim, service_level → Title case
# (joins silver.shipments EXACTLY), effective dates → DATE, numerics cast.
# Joins: customer_id must exist in silver.customers.
# Quarantine (with reason): nulls, unknown customer, invalid service
# level, inverted weight band (weight_from ≥ weight_to), unparseable /
# missing effective_from, inverted effective window, non-positive rate,
# negative min charge, duplicates — and rate cards whose weight band AND
# effective window overlap a NEWER card for the same customer + service
# level (superseded_by_overlapping_newer_rate): with the Nov-26 revision,
# the newer card must win or gold rate matching becomes ambiguous.

bronze_df = spark.table(f"{BRONZE_SCHEMA}.rate_cards")

# 1) Standardization
std = bronze_df
for col, dtype in bronze_df.dtypes:
    if dtype == "string":
        std = std.withColumn(col, F.trim(F.col(col)))

std = (std
    .withColumn("service_level", F.initcap(F.lower(F.col("service_level"))))
    .withColumn("__raw_effective_from", F.col("effective_from"))
    .withColumn("effective_from",  F.to_date(F.col("effective_from")))
    .withColumn("__raw_effective_to",   F.col("effective_to"))
    .withColumn("effective_to",    F.to_date(F.col("effective_to")))
    .withColumn("weight_from_kg",  F.col("weight_from_kg").cast("double"))
    .withColumn("weight_to_kg",    F.col("weight_to_kg").cast("double"))
    .withColumn("rate_per_kg",     F.col("rate_per_kg").cast("double"))
    .withColumn("min_charge_inr",  F.col("min_charge_inr").cast("double")))

# 2) FK join: customer must exist in silver.customers
std = (std
    .join(spark.table(f"{SILVER_SCHEMA}.customers")
              .select(F.col("customer_id").alias("__known_customer")),
          F.col("customer_id") == F.col("__known_customer"), "left"))

# 3) Dedup on rate_id, keep the latest ingested record
w = Window.partitionBy("rate_id").orderBy(F.col("_ingested_at").desc(),
                                          F.col("source_file_name").desc())
ranked = std.withColumn("__rn", F.row_number().over(w))
latest, superseded = ranked.filter(F.col("__rn") == 1), ranked.filter(F.col("__rn") > 1)

# 4) Basic validation
checks = [
    (F.col("rate_id").isNull(),                                "null_rate_id"),
    (F.col("customer_id").isNull(),                            "null_customer_id"),
    (F.col("__known_customer").isNull(),                       "unknown_customer"),
    (F.col("service_level").isNull()
     | ~F.col("service_level").isin(SERVICE_LEVELS),            "invalid_service_level"),
    (F.col("weight_from_kg").isNull() | F.col("weight_to_kg").isNull(),
                                                                "invalid_weight_band"),
    (F.col("weight_from_kg") >= F.col("weight_to_kg"),        "inverted_weight_band"),
    (F.col("rate_per_kg").isNull(),                           "invalid_rate_per_kg"),
    (F.col("rate_per_kg") <= 0,                                 "non_positive_rate_per_kg"),
    (F.col("min_charge_inr").isNotNull() & (F.col("min_charge_inr") < 0),
                                                                "negative_min_charge_inr"),
    (F.col("__raw_effective_from").isNotNull() & F.col("effective_from").isNull(),
                                                                "invalid_effective_from"),
    (F.col("effective_from").isNull(),                          "missing_effective_from"),
    (F.col("__raw_effective_to").isNotNull() & F.col("effective_to").isNull(),
                                                                "invalid_effective_to"),
    (F.col("effective_to").isNotNull() & (F.col("effective_to") < F.col("effective_from")),
                                                                "inverted_effective_window"),
]

fail_any, reasons = None, []
for cond, reason in checks:
    reasons.append(F.when(cond, F.lit(reason)))
    fail_any = cond if fail_any is None else (fail_any | cond)

basic_ok  = latest.filter(~fail_any)
basic_bad = (latest.filter(fail_any)
             .withColumn("quarantine_reason", F.concat_ws("; ", *reasons)))
dup_rows  = superseded.withColumn("quarantine_reason", F.lit("duplicate_superseded_by_newer_row"))

# 5) Overlap rule: same customer + service level, overlapping weight band
#    AND effective window. The NEWER card (higher effective_from, tie-break
#    rate_id) wins; the older overlapping card is quarantined. On clean data
#    (e.g. the Nov-26 revision closing the old window) this quarantines
#    nothing — it is a tripwire against ambiguous rate matching.
base_cols = ["rate_id", "customer_id", "service_level",
             "weight_from_kg", "weight_to_kg", "effective_from", "effective_to"]
rc = basic_ok.select(*base_cols)

a, b = rc.alias("a"), rc.alias("b")
overlaps = (a.join(b,
        (F.col("a.rate_id") != F.col("b.rate_id"))
        & (F.col("a.customer_id") == F.col("b.customer_id"))
        & (F.col("a.service_level") == F.col("b.service_level"))
        # weight bands overlap
        & (F.col("a.weight_from_kg") < F.col("b.weight_to_kg"))
        & (F.col("b.weight_from_kg") < F.col("a.weight_to_kg"))
        # effective windows overlap (null effective_to = open-ended)
        & (F.col("a.effective_to").isNull() | (F.col("b.effective_from") <= F.col("a.effective_to")))
        & (F.col("b.effective_to").isNull() | (F.col("a.effective_from") <= F.col("b.effective_to")))
    )
    # a is superseded only when b is strictly newer
    .filter((F.col("b.effective_from") > F.col("a.effective_from"))
            | ((F.col("b.effective_from") == F.col("a.effective_from"))
               & (F.col("b.rate_id") > F.col("a.rate_id"))))
    .select(F.col("a.rate_id").alias("__superseded_rate_id")).distinct())

superseded_rows = (basic_ok.join(overlaps, F.col("rate_id") == F.col("__superseded_rate_id"), "left")
    .filter(F.col("__superseded_rate_id").isNotNull())
    .drop("__superseded_rate_id")
    .withColumn("quarantine_reason", F.lit("superseded_by_overlapping_newer_rate")))

valid_rows = (basic_ok.join(overlaps, F.col("rate_id") == F.col("__superseded_rate_id"), "left")
    .filter(F.col("__superseded_rate_id").isNull())
    .drop("__superseded_rate_id"))

helper_cols = ["__rn", "__raw_effective_from", "__raw_effective_to", "__known_customer"]

# 6) Write silver + quarantine (deterministic rebuild ⇒ idempotent)
valid_rows.drop(*helper_cols).createOrReplaceTempView("_valid_rate_cards")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.rate_cards
    AS SELECT * FROM _valid_rate_cards
""")

(basic_bad.unionByName(superseded_rows)
           .unionByName(dup_rows)
           .drop(*helper_cols, *META_COLUMNS)
).createOrReplaceTempView("_quar_rate_cards")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.quarantine_rate_cards
    AS SELECT *, current_timestamp() AS quarantined_at FROM _quar_rate_cards
""")

n_ok  = spark.table(f"{SILVER_SCHEMA}.rate_cards").count()
n_q   = spark.table(f"{SILVER_SCHEMA}.quarantine_rate_cards").count()
n_ov  = superseded_rows.count()
print(f"✅ rate_cards    → silver: {n_ok:,} | quarantine: {n_q:,} (overlaps superseded: {n_ov:,})")

print("\nQuarantine reason breakdown:")
spark.table(f"{SILVER_SCHEMA}.quarantine_rate_cards") \
     .groupBy("quarantine_reason").count().orderBy(F.desc("count")).show(truncate=False)

# Nov-26 revision sanity: rate card versions per customer + service level
display(spark.sql(f"""
    SELECT customer_id, service_level, COUNT(*) AS versions,
           MIN(effective_from) AS earliest_from, MAX(COALESCE(effective_to, '9999-12-31')) AS latest_to
    FROM {SILVER_SCHEMA}.rate_cards
    GROUP BY customer_id, service_level
    ORDER BY versions DESC, customer_id LIMIT 15
"""))

# COMMAND ----------

# DBTITLE 1,Shipments: standardize, FK-validate → silver + quarantine
# ── Shipments: silver build (FK joins + business validations) ──────────
# One row per shipment. Spec:
#   * service_level ∈ {Express, Standard, Economy} (Title case)
#   * origin_hub / dest_hub must match silver.hubs.hub_code
#   * customer_id must match silver.customers
#   * booked_at / promised_by are timestamps (IST)
#   * weight_kg is a number of kilograms
# Standardized instead of quarantined (formatting variants, not data-quality
# failures): service-level abbreviations (Std/STD/ECO/EXP → canonical) and
# gram-suffixed weights ('51800 g' → 51.8 kg).
# Quarantine if: unknown customer or hub, origin = destination, weight not
# positive, or promised time before/equal to booking time — plus the basic
# null / unparseable-date / duplicate rules from the standard pattern.

bronze_df = spark.table(f"{BRONZE_SCHEMA}.shipments")

# 1) Standardization
std = bronze_df
for col, dtype in bronze_df.dtypes:
    if dtype == "string":
        std = std.withColumn(col, F.trim(F.col(col)))

std = (std
    # Service-level abbreviations in the raw data (Std/STD/ECO/EXP) are a
    # formatting variant, not a data-quality failure — map them to the
    # canonical values before validation.
    .withColumn("service_level",
        F.when(F.upper(F.col("service_level")).isin("STD", "STND", "STANDARD"), F.lit("Standard"))
         .when(F.upper(F.col("service_level")).isin("ECO", "ECN", "ECONOMY"),   F.lit("Economy"))
         .when(F.upper(F.col("service_level")).isin("EXP", "XPRESS", "EXPRESS"), F.lit("Express"))
         .otherwise(F.initcap(F.lower(F.col("service_level")))))
    .withColumn("origin_hub",    F.upper(F.col("origin_hub")))
    .withColumn("dest_hub",      F.upper(F.col("dest_hub")))
    .withColumn("__raw_booked_at",    F.col("booked_at"))
    # Raw timestamps arrive in MIXED formats: ISO 'yyyy-MM-dd HH:mm:ss' and
    # European 'dd-MM-yyyy HH:mm'. try_to_timestamp never throws — a value
    # matching neither format parses to NULL and is quarantined below as
    # invalid_booked_at / invalid_promised_by (strict to_timestamp would
    # CAST_INVALID_INPUT on the whole job instead).
    .withColumn("__booked_instant",   F.coalesce(F.expr("try_to_timestamp(booked_at, 'yyyy-MM-dd HH:mm[:ss]')"),
                                                 F.expr("try_to_timestamp(booked_at, 'dd-MM-yyyy HH:mm[:ss]')")))
    .withColumn("booked_at",   F.from_utc_timestamp(F.col("__booked_instant"), IST))
    .withColumn("__raw_promised_by",  F.col("promised_by"))
    .withColumn("__promised_instant", F.coalesce(F.expr("try_to_timestamp(promised_by, 'yyyy-MM-dd HH:mm[:ss]')"),
                                                 F.expr("try_to_timestamp(promised_by, 'dd-MM-yyyy HH:mm[:ss]')")))
    .withColumn("promised_by", F.from_utc_timestamp(F.col("__promised_instant"), IST))
    # weight_kg is a STRING in bronze; some rows record the weight in GRAMS
    # with a suffix (e.g. '51800 g') — those are standardized grams → kg
    # (÷1000). Everything else goes through try_cast, which never throws —
    # unparseable → NULL → quarantined below as invalid_weight_kg (strict
    # cast would crash the whole job with CAST_INVALID_INPUT instead).
    .withColumn("weight_kg",
        F.when(F.upper(F.col("weight_kg")).rlike("^[0-9]+(\\.[0-9]+)?\\s*G$"),
               F.round(F.expr("CAST(regexp_extract(weight_kg, '^[0-9]+(\\.[0-9]+)?', 0) AS DOUBLE)") / 1000.0, 2))
         .otherwise(F.expr("try_cast(weight_kg AS DOUBLE)")))
    .withColumn("__raw_pieces",          F.col("pieces"))
    .withColumn("pieces",        F.col("pieces").cast("int"))
    .withColumn("__raw_declared_value_inr", F.col("declared_value_inr"))
    .withColumn("declared_value_inr", F.col("declared_value_inr").cast("double")))

# 2) FK joins against the independent silver tables (left join: null = unknown)
std = (std
    .join(spark.table(f"{SILVER_SCHEMA}.customers")
              .select(F.col("customer_id").alias("__known_customer")),
          F.col("customer_id") == F.col("__known_customer"), "left")
    .join(spark.table(f"{SILVER_SCHEMA}.hubs")
              .select(F.col("hub_code").alias("__known_origin")),
          F.col("origin_hub") == F.col("__known_origin"), "left")
    .join(spark.table(f"{SILVER_SCHEMA}.hubs")
              .select(F.col("hub_code").alias("__known_dest")),
          F.col("dest_hub") == F.col("__known_dest"), "left"))

# 3) Dedup: one row per shipment_id, keep the latest ingested record
w = Window.partitionBy("shipment_id").orderBy(F.col("_ingested_at").desc(),
                                              F.col("source_file_name").desc())
ranked = std.withColumn("__rn", F.row_number().over(w))
latest     = ranked.filter(F.col("__rn") == 1)
superseded = ranked.filter(F.col("__rn") > 1)

# 4) Validation → quarantine reasons
checks = [
    (F.col("shipment_id").isNull(),                                        "null_shipment_id"),
    (F.col("customer_id").isNull(),                                       "null_customer_id"),
    (F.col("__known_customer").isNull(),                                  "unknown_customer"),
    (F.col("__known_origin").isNull(),                                    "unknown_origin_hub"),
    (F.col("__known_dest").isNull(),                                      "unknown_dest_hub"),
    (F.col("origin_hub") == F.col("dest_hub"),                          "origin_same_as_destination"),
    (F.col("weight_kg").isNull(),                                         "invalid_weight_kg"),
    (F.col("weight_kg") <= 0,                                             "weight_not_positive"),
    (F.col("__raw_booked_at").isNotNull() & F.col("__booked_instant").isNull(),     "invalid_booked_at"),
    (F.col("__raw_promised_by").isNotNull() & F.col("__promised_instant").isNull(), "invalid_promised_by"),
    (F.col("__booked_instant").isNull() | F.col("__promised_instant").isNull(),   "missing_booked_or_promised_time"),
    (F.col("__promised_instant") <= F.col("__booked_instant"),              "promised_not_after_booked"),
    (F.col("service_level").isNull()
     | ~F.col("service_level").isin(SERVICE_LEVELS),                       "invalid_service_level"),
    (F.col("__raw_pieces").isNotNull() & F.col("pieces").isNull(),               "invalid_pieces"),
    (F.col("pieces").isNotNull() & (F.col("pieces") <= 0),                 "non_positive_pieces"),
    (F.col("__raw_declared_value_inr").isNotNull() & F.col("declared_value_inr").isNull(),
                                                                    "invalid_declared_value_inr"),
    (F.col("declared_value_inr").isNotNull() & (F.col("declared_value_inr") < 0), "negative_declared_value_inr"),
]

fail_any, reasons = None, []
for cond, reason in checks:
    reasons.append(F.when(cond, F.lit(reason)))
    fail_any = cond if fail_any is None else (fail_any | cond)

valid_rows   = latest.filter(~fail_any)
invalid_rows = (latest.filter(fail_any)
                .withColumn("quarantine_reason", F.concat_ws("; ", *reasons)))
dup_rows = superseded.withColumn("quarantine_reason", F.lit("duplicate_superseded_by_newer_row"))

helper_cols = ["__rn", "__raw_booked_at", "__booked_instant", "__raw_promised_by",
               "__promised_instant", "__known_customer", "__known_origin", "__known_dest",
               "__raw_pieces", "__raw_declared_value_inr"]
quarantined = (invalid_rows.unionByName(dup_rows)
               .drop(*helper_cols, *META_COLUMNS))

# 5) Write silver + quarantine (deterministic rebuild ⇒ idempotent)
valid_rows.drop(*helper_cols, *META_COLUMNS).createOrReplaceTempView("_valid_shipments")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.shipments
    AS SELECT * FROM _valid_shipments
""")

quarantined.createOrReplaceTempView("_quar_shipments")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.quarantine_shipments
    AS SELECT *, current_timestamp() AS quarantined_at FROM _quar_shipments
""")

n_ok  = spark.table(f"{SILVER_SCHEMA}.shipments").count()
n_q   = spark.table(f"{SILVER_SCHEMA}.quarantine_shipments").count()
n_dup = dup_rows.count()
print(f"✅ shipments    → silver: {n_ok:,} | quarantine: {n_q:,} (duplicates: {n_dup:,})")

print("\nQuarantine reason breakdown:")
quarantined.groupBy("quarantine_reason").count().orderBy(F.desc("count")).show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Shipment events: standardize, validate → silver + quarantine
# ── Shipment events: silver build (incremental-friendly) ──────────────
# One row per event. Standardization:
#   * event_type → UPPER case (must be one of the 6 known types)
#   * event_ts   → timestamp, converted to Indian Standard Time (IST)
# Quarantine (with reason) if:
#   * event time is LATER than the end of the delivery period of the file
#     it arrived in — anchored on the moment that file's batch was ingested
#     into bronze: an event dated after its file's delivery period closed
#     is impossible (future-dated event)
#   * the event's shipment is NOT in the trusted silver.shipments table
#   * a line in the event file cannot be read (no parseable core fields)
#   * plus basics: null event_id, unparseable event_ts, unknown event type
#
# INCREMENTAL by design: bronze.shipment_events grows via the Auto Loader
# checkpoint in 01_bronze (only NEW event files are appended there). This
# cell deterministically rebuilds silver from the CURRENT bronze state, so
# when a new event file lands: re-run 01_bronze (only that file ingests) →
# re-run this cell (silver refreshes to include it). Never duplicates.

EVENT_TYPES = ["PICKED_UP", "DEPARTED_HUB", "ARRIVED_HUB",
               "OUT_FOR_DELIVERY", "DELIVERY_FAILED", "DELIVERED"]
IST = "Asia/Kolkata"

bronze_df = spark.table(f"{BRONZE_SCHEMA}.shipment_events")

# 1) Standardization
std = bronze_df
for col, dtype in bronze_df.dtypes:
    if dtype == "string":
        std = std.withColumn(col, F.trim(F.col(col)))

std = (std
    .withColumn("event_type", F.upper(F.col("event_type")))
    .withColumn("hub_code",   F.upper(F.col("hub_code")))
    .withColumn("__raw_event_ts", F.col("event_ts"))
    .withColumn("__event_ts_instant", F.to_timestamp(F.col("__raw_event_ts")))
    # Parse the device timestamp (UTC instant), then shift to IST wall-clock
    # for storage. If the raw strings turn out to be IST local times, remove
    # the from_utc_timestamp shift.
    .withColumn("event_ts", F.from_utc_timestamp(F.col("__event_ts_instant"), IST)))

# 2) FK joins: the shipment must exist in the TRUSTED shipments table;
#    a non-null hub_code must match silver.hubs (null hub allowed where
#    the device does not supply one)
std = (std
    .join(spark.table(f"{SILVER_SCHEMA}.shipments")
              .select(F.col("shipment_id").alias("__known_shipment")),
          F.col("shipment_id") == F.col("__known_shipment"), "left")
    .join(spark.table(f"{SILVER_SCHEMA}.hubs")
              .select(F.col("hub_code").alias("__known_hub")),
          F.col("hub_code") == F.col("__known_hub"), "left"))

# 3) Dedup: one row per event_id, keep the latest ingested record
w = Window.partitionBy("event_id").orderBy(F.col("_ingested_at").desc(),
                                           F.col("source_file_name").desc())
ranked = std.withColumn("__rn", F.row_number().over(w))
latest     = ranked.filter(F.col("__rn") == 1)
superseded = ranked.filter(F.col("__rn") > 1)

# 4) Validation → quarantine reasons
checks = [
    (F.col("event_id").isNull() & F.col("shipment_id").isNull()
     & F.col("event_type").isNull(),                        "unreadable_event_line"),
    (F.col("event_id").isNull(),                             "null_event_id"),
    (F.col("__raw_event_ts").isNotNull() & F.col("__event_ts_instant").isNull(),
                                                               "invalid_event_ts"),
    (F.col("event_ts").isNull(),                             "missing_event_ts"),
    (F.col("__event_ts_instant") > F.col("_ingested_at"),
                                                               "event_after_file_delivery_period"),
    (F.col("__known_shipment").isNull(),                     "unknown_shipment"),
    (F.col("hub_code").isNotNull() & F.col("__known_hub").isNull(),
                                                              "unknown_event_hub"),
    (F.col("event_type").isNull() | ~F.col("event_type").isin(EVENT_TYPES),
                                                               "invalid_event_type"),
]

fail_any, reasons = None, []
for cond, reason in checks:
    reasons.append(F.when(cond, F.lit(reason)))
    fail_any = cond if fail_any is None else (fail_any | cond)

valid_rows   = latest.filter(~fail_any)
invalid_rows = (latest.filter(fail_any)
                .withColumn("quarantine_reason", F.concat_ws("; ", *reasons)))
dup_rows = superseded.withColumn("quarantine_reason", F.lit("duplicate_superseded_by_newer_row"))

helper_cols = ["__rn", "__raw_event_ts", "__event_ts_instant", "__known_shipment", "__known_hub"]
quarantined = (invalid_rows.unionByName(dup_rows)
               .drop(*helper_cols, *META_COLUMNS, "_rescued_data"))

# 5) Write silver + quarantine (deterministic rebuild ⇒ idempotent)
valid_rows.drop(*helper_cols, *META_COLUMNS, "_rescued_data") \
         .createOrReplaceTempView("_valid_shipment_events")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.shipment_events
    AS SELECT * FROM _valid_shipment_events
""")

quarantined.createOrReplaceTempView("_quar_shipment_events")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.quarantine_shipment_events
    AS SELECT *, current_timestamp() AS quarantined_at FROM _quar_shipment_events
""")

n_ok  = spark.table(f"{SILVER_SCHEMA}.shipment_events").count()
n_q   = spark.table(f"{SILVER_SCHEMA}.quarantine_shipment_events").count()
n_dup = dup_rows.count()
print(f"✅ shipment_events → silver: {n_ok:,} | quarantine: {n_q:,} (duplicates: {n_dup:,})")

print("\nQuarantine reason breakdown:")
quarantined.groupBy("quarantine_reason").count().orderBy(F.desc("count")).show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Driver dimension: SCD-2 from master + change files
from pyspark.sql import functions as F, Window

# ── Driver dimension: hybrid SCD from master + change files ────────────
# RULES implemented:
# 1. home_hub / vehicle_id / employment_type keep FULL history (SCD-2):
#    any change to them opens a new version, valid from the change's
#    effective_date until the next version starts.
# 2. phone is Type-1: the latest phone (by effective date) overwrites —
#    no new version. driver_name / licence_no behave the same way.
# 3. a change altering none of the tracked attributes creates NO version.
# 4. changes apply in effective-date order; a change dated EARLIER than
#    the start of the driver's initial version (joined_on, or the first
#    change for change-only drivers) is NOT applied → quarantined.
# 5. a driver that exists only in change files is added to the dimension.
# 6. idempotent: the dimension is deterministically rebuilt from bronze
#    with per-(driver, effective_date) dedup — re-running, or re-delivering
#    the same change file, never applies a change twice.

MASTER_ATTRS = ["driver_id", "driver_name", "phone", "licence_no",
                "home_hub", "vehicle_id", "employment_type", "joined_on"]

known_hubs     = spark.table(f"{SILVER_SCHEMA}.hubs").select(F.col("hub_code").alias("__hub"))
known_vehicles = spark.table(f"{SILVER_SCHEMA}.vehicles").select(F.col("vehicle_id").alias("__veh"))


def standardize_drivers(df, date_cols):
    for col, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(col, F.trim(F.col(col)))
    df = (df.withColumn("home_hub",       F.upper(F.col("home_hub")))
            .withColumn("employment_type", F.upper(F.col("employment_type"))))
    for c in date_cols:
        df = df.withColumn(f"__raw_{c}", F.col(c)).withColumn(c, F.to_date(F.col(c)))
    return df


def process_driver_source(df, dedup_keys, date_cols, source_name):
    """Standardized source → (valid rows, quarantined rows with reasons)."""
    raw_cols = [f"__raw_{c}" for c in date_cols]

    # dedup keep latest (re-delivered files/rows do nothing twice — rule 6)
    w = Window.partitionBy(*dedup_keys).orderBy(F.col("_ingested_at").desc(),
                                                F.col("source_file_name").desc())
    ranked = df.withColumn("__rn", F.row_number().over(w))
    latest, superseded = ranked.filter(F.col("__rn") == 1), ranked.filter(F.col("__rn") > 1)

    latest = (latest
        .join(F.broadcast(known_hubs),     F.col("home_hub") == F.col("__hub"), "left")
        .join(F.broadcast(known_vehicles), F.col("vehicle_id") == F.col("__veh"), "left"))

    checks = [
        (F.col("driver_id").isNull(),                            "null_driver_id"),
        (F.col("driver_name").isNull(),                          "null_driver_name"),
        (F.col("employment_type").isNull(),                      "null_employment_type"),
        (F.col("__raw_joined_on").isNotNull() & F.col("joined_on").isNull(),
                                                                "invalid_joined_on"),
        (F.col("__hub").isNull(),                                "unknown_home_hub"),
        (F.col("__veh").isNull(),                                "unknown_vehicle"),
    ]
    if "effective_date" in date_cols:
        checks += [
            (F.col("effective_date").isNull(),                     "missing_effective_date"),
            (F.col("__raw_effective_date").isNotNull() & F.col("effective_date").isNull(),
                                                                "invalid_effective_date"),
        ]

    fail_any, reasons = None, []
    for cond, reason in checks:
        reasons.append(F.when(cond, F.lit(reason)))
        fail_any = cond if fail_any is None else (fail_any | cond)

    helper_cols = ["__rn", "__hub", "__veh"] + raw_cols
    valid     = latest.filter(~fail_any).drop(*helper_cols)
    # quarantine_reason must be added BEFORE dropping helper_cols — the
    # reason expressions reference the __raw_* columns being dropped
    invalid   = (latest.filter(fail_any)
                 .withColumn("quarantine_reason", F.concat_ws("; ", *reasons))
                 .drop(*helper_cols))
    dupes     = (superseded.drop("__rn", *raw_cols)
                 .withColumn("quarantine_reason", F.lit("duplicate_superseded_by_newer_row")))
    quarantined = (invalid.unionByName(dupes)
                   .withColumn("source", F.lit(source_name)))
    return valid, quarantined


# ---- 1. Load, standardize, validate both sources ──────────────────────
master  = standardize_drivers(spark.table(f"{BRONZE_SCHEMA}.drivers"), ["joined_on"])
changes = standardize_drivers(spark.table(f"{BRONZE_SCHEMA}.driver_changes"),
                              ["effective_date", "joined_on"])

valid_master,  quar_master  = process_driver_source(master,  ["driver_id"],
                                                    ["joined_on"], "master")
valid_changes, quar_changes = process_driver_source(changes, ["driver_id", "effective_date"],
                                                    ["effective_date", "joined_on"], "change")

# ---- 2. Rule 4: changes dated before the driver's initial version -----
initial_starts = valid_master.select("driver_id", F.col("joined_on").alias("__initial_start"))
chg = valid_changes.join(F.broadcast(initial_starts), "driver_id", "left")

skipped = (chg.filter(F.col("__initial_start").isNotNull()
                      & (F.col("effective_date") < F.col("__initial_start")))
             .drop("__initial_start")
             .withColumn("source", F.lit("change"))
             .withColumn("quarantine_reason", F.lit("change_before_current_version")))
applied = (chg.filter(F.col("__initial_start").isNull()
                    | (F.col("effective_date") >= F.col("__initial_start")))
             .drop("__initial_start"))

# ---- 3. Timeline: one row per (driver, date), master + applied changes --
TL_COLS = MASTER_ATTRS + ["seq_date", "source", "_ingested_at", "source_file_name"]
timeline = (
    valid_master.withColumn("seq_date", F.col("joined_on"))
                .withColumn("source",   F.lit("master")).select(*TL_COLS)
    .unionByName(
        applied.withColumn("seq_date", F.col("effective_date"))
               .withColumn("source",   F.lit("change")).select(*TL_COLS))
)

# same-date collision (change on the master's joined_on): latest wins,
# a change row beats a master row on equal ingest time
w_dedup = (Window.partitionBy("driver_id", "seq_date")
           .orderBy(F.col("_ingested_at").desc(),
                    F.when(F.col("source") == "change", 1).otherwise(0).desc()))
timeline = (timeline.withColumn("__rn2", F.row_number().over(w_dedup))
                    .filter(F.col("__rn2") == 1).drop("__rn2"))

# ---- 4. Version boundaries: tracked attribute changed (rules 1 & 3) ───
w_tl = Window.partitionBy("driver_id").orderBy("seq_date")
tl = (timeline
    .withColumn("__rn3",     F.row_number().over(w_tl))
    .withColumn("__prev_hub", F.lag("home_hub").over(w_tl))
    .withColumn("__prev_veh", F.lag("vehicle_id").over(w_tl))
    .withColumn("__prev_emp", F.lag("employment_type").over(w_tl)))

version_starts = tl.filter(
    (F.col("__rn3") == 1)                          # first record → version 1 (rule 5)
    | (F.col("home_hub")       != F.col("__prev_hub"))   # tracked attr changed → new version
    | (F.col("vehicle_id")     != F.col("__prev_veh"))
    | (F.col("employment_type") != F.col("__prev_emp"))
).withColumn("valid_from", F.col("seq_date"))

# ---- 5. Type-1 attributes: latest non-null value (rule 2) ────────────
w_last = Window.partitionBy("driver_id").orderBy(F.col("seq_date").desc(),
                                                 F.col("_ingested_at").desc())
w_full = (Window.partitionBy("driver_id").orderBy("seq_date", "_ingested_at")
          .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))
type1 = (timeline
    .withColumn("__rn4",      F.row_number().over(w_last))
    .withColumn("driver_name", F.last("driver_name", True).over(w_full))
    .withColumn("phone",       F.last("phone",       True).over(w_full))
    .withColumn("licence_no",   F.last("licence_no",   True).over(w_full))
    .withColumn("joined_on",   F.first("joined_on",   True).over(w_full))
    .filter(F.col("__rn4") == 1)
    .select("driver_id", "driver_name", "phone", "licence_no", "joined_on"))

# ---- 6. Assemble versions: valid_from → valid_to, is_current ──────────
w_v = Window.partitionBy("driver_id").orderBy("valid_from")
drivers_dim = (version_starts
    .withColumn("valid_to",   F.lead("valid_from").over(w_v))
    .withColumn("is_current", F.col("valid_to").isNull())
    .withColumn("version_no", F.row_number().over(w_v))
    # version_starts still carries per-version copies of the Type-1
    # attributes; drop them — type1 supplies the LATEST values (rule 2),
    # and keeping both sets makes the select below ambiguous
    .drop("driver_name", "phone", "licence_no", "joined_on")
    .join(F.broadcast(type1), "driver_id")
    .select("driver_id", "version_no", "driver_name", "phone", "licence_no",
            "home_hub", "vehicle_id", "employment_type", "joined_on",
            "valid_from", "valid_to", "is_current")
    .orderBy("driver_id", "version_no"))

# ---- 7. Write silver + quarantine (deterministic rebuild ⇒ idempotent) ─
drivers_dim.createOrReplaceTempView("_valid_drivers_dim")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.drivers
    AS SELECT * FROM _valid_drivers_dim
""")

quarantine_all = (quar_master.withColumn("effective_date", F.lit(None).cast("date"))
    .unionByName(quar_changes)
    .unionByName(skipped))
quarantine_all.drop(*META_COLUMNS).createOrReplaceTempView("_quar_drivers")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.quarantine_drivers
    AS SELECT *, current_timestamp() AS quarantined_at FROM _quar_drivers
""")

n_drv   = spark.sql(f"SELECT COUNT(DISTINCT driver_id) FROM {SILVER_SCHEMA}.drivers").collect()[0][0]
n_vers  = spark.table(f"{SILVER_SCHEMA}.drivers").count()
print(f"✅ drivers        → silver: {n_drv:,} drivers / {n_vers:,} versions "
      f"| quarantine: {quarantine_all.count():,}")

print("\nQuarantine reason breakdown (by source):")
quarantine_all.groupBy("source", "quarantine_reason").count() \
              .orderBy(F.desc("count")).show(truncate=False)

print("Sample: drivers with more than one version")
display(spark.sql(f"""
    SELECT driver_id, version_no, home_hub, vehicle_id, employment_type,
           valid_from, valid_to, is_current
    FROM {SILVER_SCHEMA}.drivers
    WHERE driver_id IN (SELECT driver_id FROM {SILVER_SCHEMA}.drivers
                        GROUP BY driver_id HAVING COUNT(*) > 1)
    ORDER BY driver_id, version_no LIMIT 20
"""))

# COMMAND ----------

# DBTITLE 1,Link events to driver version valid at event time
# ── Link every event to the driver version valid at event time ────────
# Rule: each event that carries a driver_id is attributed to the version
# of that driver valid on the event's date (IST) — day-level comparison,
# because driver versions are effective from DATES. Adds driver_version_no
# and driver_home_hub (the hub the delivery is credited to — fleet
# manager's requirement) to silver.shipment_events.
# Idempotent: deterministic rebuild of the same events + current dimension.

events  = spark.table(f"{SILVER_SCHEMA}.shipment_events")
drivers = spark.table(f"{SILVER_SCHEMA}.drivers")

# rename driver-side join keys to avoid ambiguity
drv = drivers.select(
    F.col("driver_id").alias("__d_driver_id"),
    F.col("version_no").alias("driver_version_no"),
    F.col("home_hub").alias("driver_home_hub"),
    F.col("employment_type").alias("driver_employment_type"),
    "valid_from", "valid_to")

ev = events.withColumn("__event_date", F.to_date(F.col("event_ts")))

linked = (ev
    .join(drv,
          (F.col("driver_id") == F.col("__d_driver_id"))
          & (F.col("__event_date") >= F.col("valid_from"))
          & (F.col("valid_to").isNull() | (F.col("__event_date") < F.col("valid_to"))),
          "left")
    .drop("__event_date", "__d_driver_id", "valid_from", "valid_to"))

linked.createOrReplaceTempView("_valid_events_linked")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.shipment_events
    AS SELECT * FROM _valid_events_linked
""")

n_events      = spark.table(f"{SILVER_SCHEMA}.shipment_events").count()
n_with_driver = spark.sql(f"""
    SELECT COUNT(*) FROM {SILVER_SCHEMA}.shipment_events WHERE driver_id IS NOT NULL
""").collect()[0][0]
n_linked      = spark.sql(f"""
    SELECT COUNT(*) FROM {SILVER_SCHEMA}.shipment_events WHERE driver_version_no IS NOT NULL
""").collect()[0][0]
print(f"✅ events: {n_events:,} total | {n_with_driver:,} carry a driver | "
      f"{n_linked:,} linked to a driver version")
print("   (events carrying a driver but NOT linked must be 0 — a gap means "
      "the driver dimension is missing a version covering that event date)")

# quick attribution sample: deliveries credited to hubs via driver version
display(spark.sql(f"""
    SELECT event_type, driver_home_hub, COUNT(*) AS cnt
    FROM {SILVER_SCHEMA}.shipment_events
    WHERE driver_id IS NOT NULL
    GROUP BY event_type, driver_home_hub
    ORDER BY cnt DESC LIMIT 15
"""))

# COMMAND ----------

# DBTITLE 1,Invoices: standardize, FK-validate → silver + quarantine
# ── Invoices: silver build (FK join + billed-to cross-check) ──────────
# One row per invoice. Standardization:
#   * invoice_date → DATE; billed_weight_kg / billed_amount_inr / gst_inr → numbers
# Joins: shipment_id must exist in the TRUSTED silver.shipments, and the
# invoice's customer must match that shipment's customer (billed-to check).
# Quarantine (with reason): null invoice id / customer, unknown shipment,
# customer mismatch with shipment, unparseable or missing invoice date,
# invalid / non-positive billed weight, invalid or negative billed amount,
# missing GST — plus duplicates (dedup keeps the latest ingested row).

bronze_df = spark.table(f"{BRONZE_SCHEMA}.invoices")

# 1) Standardization
std = bronze_df
for col, dtype in bronze_df.dtypes:
    if dtype == "string":
        std = std.withColumn(col, F.trim(F.col(col)))

std = (std
    .withColumn("__raw_invoice_date", F.col("invoice_date"))
    .withColumn("invoice_date",    F.to_date(F.col("invoice_date")))
    .withColumn("billed_weight_kg",  F.col("billed_weight_kg").cast("double"))
    .withColumn("billed_amount_inr", F.col("billed_amount_inr").cast("double"))
    .withColumn("__raw_gst_inr",      F.col("gst_inr"))
    .withColumn("gst_inr",           F.col("gst_inr").cast("double")))

# 2) Join: trusted shipment — validates the FK AND brings the shipment's
#    customer_id for the billed-to cross-check
std = (std
    .join(spark.table(f"{SILVER_SCHEMA}.shipments")
              .select(F.col("shipment_id").alias("__known_shipment"),
                      F.col("customer_id").alias("__sh_customer")),
          F.col("shipment_id") == F.col("__known_shipment"), "left"))

# 3) Dedup: one row per invoice_id, keep the latest ingested record
w = Window.partitionBy("invoice_id").orderBy(F.col("_ingested_at").desc(),
                                              F.col("source_file_name").desc())
ranked = std.withColumn("__rn", F.row_number().over(w))
latest     = ranked.filter(F.col("__rn") == 1)
superseded = ranked.filter(F.col("__rn") > 1)

# 4) Validation → quarantine reasons
checks = [
    (F.col("invoice_id").isNull(),                                          "null_invoice_id"),
    (F.col("customer_id").isNull(),                                         "null_customer_id"),
    (F.col("__known_shipment").isNull(),                                    "unknown_shipment"),
    (F.col("__sh_customer").isNotNull()
     & (F.col("customer_id") != F.col("__sh_customer")),                   "customer_mismatch_with_shipment"),
    (F.col("__raw_invoice_date").isNotNull() & F.col("invoice_date").isNull(), "invalid_invoice_date"),
    (F.col("invoice_date").isNull(),                                        "missing_invoice_date"),
    (F.col("billed_weight_kg").isNull(),                                    "invalid_billed_weight_kg"),
    (F.col("billed_weight_kg") <= 0,                                       "billed_weight_not_positive"),
    (F.col("billed_amount_inr").isNull(),                                  "invalid_billed_amount_inr"),
    (F.col("billed_amount_inr") < 0,                                       "negative_billed_amount_inr"),
    (F.col("__raw_gst_inr").isNotNull() & F.col("gst_inr").isNull(),              "invalid_gst_inr"),
]

fail_any, reasons = None, []
for cond, reason in checks:
    reasons.append(F.when(cond, F.lit(reason)))
    fail_any = cond if fail_any is None else (fail_any | cond)

# Missing GST (raw null) is NOT fatal — default it to 0 and FLAG it
# transparently, so a valid invoice is never dropped just because GST
# wasn't populated. Unparseable GST (raw non-null, cast null) still
# quarantines above.
valid_rows   = (latest.filter(~fail_any)
    .withColumn("gst_missing_defaulted", F.col("__raw_gst_inr").isNull())
    .withColumn("gst_inr", F.coalesce(F.col("gst_inr"), F.lit(0.0))))
invalid_rows = (latest.filter(fail_any)
                .withColumn("quarantine_reason", F.concat_ws("; ", *reasons)))
dup_rows = superseded.withColumn("quarantine_reason", F.lit("duplicate_superseded_by_newer_row"))

helper_cols = ["__rn", "__raw_invoice_date", "__raw_gst_inr", "__known_shipment", "__sh_customer"]
quarantined = (invalid_rows.unionByName(dup_rows)
               .drop(*helper_cols, *META_COLUMNS))

# 5) Write silver + quarantine (deterministic rebuild ⇒ idempotent)
valid_rows.drop(*helper_cols, *META_COLUMNS).createOrReplaceTempView("_valid_invoices")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.invoices
    AS SELECT * FROM _valid_invoices
""")

quarantined.createOrReplaceTempView("_quar_invoices")
spark.sql(f"""
    CREATE OR REPLACE TABLE {SILVER_SCHEMA}.quarantine_invoices
    AS SELECT *, current_timestamp() AS quarantined_at FROM _quar_invoices
""")

n_ok  = spark.table(f"{SILVER_SCHEMA}.invoices").count()
n_q   = spark.table(f"{SILVER_SCHEMA}.quarantine_invoices").count()
n_dup = dup_rows.count()
print(f"✅ invoices      → silver: {n_ok:,} | quarantine: {n_q:,} (duplicates: {n_dup:,})")

print("\nQuarantine reason breakdown:")
quarantined.groupBy("quarantine_reason").count().orderBy(F.desc("count")).show(truncate=False)

# NOTE: shipments invoiced MORE THAN ONCE are not quarantined here — they are
# valid records individually; the gold reconciliation will surface them as
# billing exceptions instead of dropping data.
n_multi = spark.sql(f"""
    SELECT COUNT(*) FROM
        (SELECT shipment_id FROM {SILVER_SCHEMA}.invoices
         GROUP BY shipment_id HAVING COUNT(*) > 1)
""").collect()[0][0]
print(f"Shipments invoiced more than once (left in silver — flag in gold): {n_multi}")

# COMMAND ----------

# DBTITLE 1,Verify silver tables
# ── Verify: silver row counts + quarantine summary ───────────────────────
ALL_SILVER = {**SILVER_TABLES, "rate_cards": {"pk": "rate_id"},
             "shipments": {"pk": "shipment_id"},
             "shipment_events": {"pk": "event_id"}, "invoices": {"pk": "invoice_id"}}

print("SILVER tables:")
for table_name in ALL_SILVER:
    n = spark.table(f"{SILVER_SCHEMA}.{table_name}").count()
    print(f"  {SILVER_SCHEMA}.{table_name}: {n:,} rows")

print("\nQUARANTINE tables (dropped records — 0 rows = all data passed):")
for table_name in ALL_SILVER:
    q = spark.table(f"{SILVER_SCHEMA}.quarantine_{table_name}")
    n_q = q.count()
    print(f"  quarantine_{table_name}: {n_q:,} rows")
    if n_q > 0:
        q.groupBy("quarantine_reason").count().show(truncate=False)

# Primary-key uniqueness check in silver (must always be true after dedup)
print("PK uniqueness check:")
for table_name, cfg in ALL_SILVER.items():
    dupes = (spark.table(f"{SILVER_SCHEMA}.{table_name}")
             .groupBy(cfg["pk"]).count().filter("count > 1").count())
    print(f"  {table_name}: {cfg['pk']} duplicates = {dupes}")

print("\nService level distribution in silver.shipments:")
display(spark.sql(f"""
    SELECT service_level, COUNT(*) AS cnt
    FROM {SILVER_SCHEMA}.shipments
    GROUP BY service_level
"""))

print("Event type distribution in silver.shipment_events:")
display(spark.sql(f"""
    SELECT event_type, COUNT(*) AS cnt
    FROM {SILVER_SCHEMA}.shipment_events
    GROUP BY event_type
    ORDER BY cnt DESC
"""))

print("Driver dimension (silver.drivers):")
n_drivers  = spark.sql(f"SELECT COUNT(DISTINCT driver_id) FROM {SILVER_SCHEMA}.drivers").collect()[0][0]
n_versions = spark.table(f"{SILVER_SCHEMA}.drivers").count()
n_current  = spark.sql(f"SELECT COUNT(*) FROM {SILVER_SCHEMA}.drivers WHERE is_current").collect()[0][0]
print(f"  drivers: {n_drivers:,} | total versions: {n_versions:,} | current versions: {n_current:,}")

bad_current = spark.sql(f"""
    SELECT driver_id, SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS n_current
    FROM {SILVER_SCHEMA}.drivers
    GROUP BY driver_id HAVING n_current != 1
""").count()
print(f"  drivers without exactly ONE current version: {bad_current} (must be 0)")

qdrv = spark.table(f"{SILVER_SCHEMA}.quarantine_drivers")
print(f"  quarantine_drivers rows: {qdrv.count():,}")
if qdrv.count() > 0:
    qdrv.groupBy("source", "quarantine_reason").count().show(truncate=False)

print("\nInvoice amount sanity (silver.invoices):")
display(spark.sql(f"""
    SELECT COUNT(*)                       AS invoices,
           ROUND(SUM(billed_amount_inr), 2) AS total_billed_excl_gst,
           ROUND(SUM(gst_inr), 2)           AS total_gst,
           ROUND(SUM(billed_amount_inr + gst_inr), 2) AS total_incl_gst
    FROM {SILVER_SCHEMA}.invoices
"""))

print("\nVersions per driver:")
display(spark.sql(f"""
    SELECT n_versions, COUNT(*) AS drivers
    FROM (SELECT driver_id, COUNT(*) AS n_versions
          FROM {SILVER_SCHEMA}.drivers GROUP BY driver_id)
    GROUP BY n_versions ORDER BY n_versions
"""))
