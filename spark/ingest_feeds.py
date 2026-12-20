"""ShelfTruth ingestion job (PySpark): landing -> clean + quarantine + audit.

For each of the four feeds, for the arrival day(s) you ask for:
  1. Read the raw files exactly as they arrived, with every value kept as text.
  2. Map schema changes (picks renamed qty -> quantity on 2016-04-08).
  3. Validate: safe type conversion, required fields, allowed values.
     Rows that fail go to quarantine with a reason; nothing is silently dropped.
  4. Remove duplicates on each feed's business key, with a window function.
  5. Write clean Parquet, quarantine Parquet and one audit row per feed per day.

Usage:
  python spark/ingest_feeds.py               # every arrival day (a backfill)
  python spark/ingest_feeds.py 2016-03-16    # one arrival day (what Airflow will run)

Re-running a day overwrites only that day's output, so runs are idempotent.
"""
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

LANDING = "data/landing"
OUTPUT = {"clean": "data/clean", "quarantine": "data/quarantine", "audit": "data/audit"}

# The business key is what makes a row unique in each feed
FEEDS = {
    "pos_sales":       {"format": "csv",  "key": ["business_date", "store_id", "item_id"]},
    "receipts":        {"format": "csv",  "key": ["receipt_id"]},
    "onhand_snapshot": {"format": "csv",  "key": ["business_date", "store_id", "item_id"]},
    "opd_picks":       {"format": "json", "key": ["pick_id"]},
}
PICK_COLUMNS = ["pick_id", "order_id", "store_id", "item_id", "qty", "quantity",
                "pick_status", "picked_at", "substitute_item_id"]
PICK_STATUSES = ["PICKED", "NIL_PICK", "SUBSTITUTED"]
TIMESTAMP_FORMATS = ["yyyy-MM-dd'T'HH:mm:ss", "MM/dd/yyyy hh:mm:ss a"]  # CA/WI and TX styles


def start_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("shelftruth-ingest")
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # overwrite only the days we run
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")  # BigQuery-friendly
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_raw(spark: SparkSession, feed: str, day: str | None) -> DataFrame:
    """Read landing files as text. The folder name dt=... becomes the arrival date."""
    base = f"{LANDING}/{feed}"
    path = f"{base}/dt={day}" if day else f"{base}/dt=*"
    reader = spark.read.option("basePath", base)
    if FEEDS[feed]["format"] == "csv":
        df = reader.option("header", True).csv(path)                 # no schema = all text
    else:
        df = reader.option("primitivesAsString", True).json(path)    # numbers kept as text too
    return (df.withColumn("arrival_date", F.col("dt").cast("string"))
              .withColumn("source_file", F.col("_metadata.file_path"))
              .drop("dt"))


def first_failure(*rules) -> F.Column:
    """Return the reason for the first rule a row breaks, or null if it passes them all."""
    reason = F.lit(None).cast("string")
    for condition, message in reversed(rules):
        reason = F.when(condition, F.lit(message)).otherwise(reason)
    return reason


def blank(col: str) -> F.Column:
    return F.col(col).isNull() | (F.trim(F.col(col)) == "")


def validate(feed: str, raw: DataFrame) -> tuple[DataFrame, DataFrame, list[str]]:
    """Convert types safely and attach a reject_reason. Also report unexpected columns."""
    unknown = []
    if feed == "opd_picks":
        unknown = sorted(set(raw.columns) - set(PICK_COLUMNS) - {"arrival_date", "source_file"})
        for col in PICK_COLUMNS:                   # a missing column becomes all-null
            if col not in raw.columns:
                raw = raw.withColumn(col, F.lit(None).cast("string"))
        picked_ts = F.coalesce(*[F.try_to_timestamp("picked_at", F.lit(f)) for f in TIMESTAMP_FORMATS])
        typed = (raw
                 .withColumn("schema_version", F.when(F.col("quantity").isNotNull(), "v2").otherwise("v1"))
                 .withColumn("quantity_num", F.coalesce("quantity", "qty").try_cast("int"))
                 .withColumn("picked_ts", picked_ts)
                 .withColumn("business_date_d", F.to_date("picked_ts")))
        reason = first_failure(
            (blank("pick_id"), "missing pick_id"),
            (blank("item_id"), "missing item_id"),
            (blank("store_id"), "missing store_id"),
            (F.col("quantity_num").isNull(), "quantity not a number"),
            (F.col("quantity_num") <= 0, "quantity not positive"),
            (~F.col("pick_status").isin(PICK_STATUSES), "unknown pick_status"),
            (F.col("picked_ts").isNull(), "unreadable picked_at"),
        )
        clean_cols = [F.col("pick_id"), F.col("order_id"), F.col("business_date_d").alias("business_date"),
                      F.col("store_id"), F.col("item_id"), F.col("quantity_num").alias("quantity"),
                      F.col("pick_status"), F.col("picked_ts").alias("picked_at"),
                      F.col("substitute_item_id"), F.col("schema_version")]
    else:
        qty_col = {"pos_sales": "units_sold", "receipts": "qty_received",
                   "onhand_snapshot": "on_hand_qty"}[feed]
        typed = (raw.withColumn("business_date_d", F.try_to_date("business_date", "yyyy-MM-dd"))
                    .withColumn("qty_num", F.col(qty_col).try_cast("int")))
        rules = [(blank("store_id"), "missing store_id"),
                 (blank("item_id"), "missing item_id"),
                 (F.col("business_date_d").isNull(), "unreadable business_date"),
                 (F.col("qty_num").isNull(), f"{qty_col} not a number")]
        if feed == "receipts":
            rules = [(blank("receipt_id"), "missing receipt_id")] + rules
            rules.append((F.col("qty_num") <= 0, "qty_received not positive"))
        else:
            rules.append((F.col("qty_num") < 0, f"negative {qty_col}"))
        reason = first_failure(*rules)
        clean_cols = ([F.col("receipt_id")] if feed == "receipts" else []) + [
            F.col("business_date_d").alias("business_date"), F.col("store_id"), F.col("item_id"),
            F.col("qty_num").alias(qty_col)]
        if feed == "pos_sales":
            clean_cols.append(F.col("unit_price").try_cast("double").alias("unit_price"))

    meta = [F.to_date("arrival_date").alias("arrival_date"), F.col("source_file"),
            F.col("arrival_date").alias("dt")]
    validated = typed.withColumn("reject_reason", reason)
    clean = validated.filter(F.col("reject_reason").isNull()).select(*clean_cols, *meta)
    raw_cols = [c for c in raw.columns if c not in ("arrival_date", "source_file")]
    rejected = validated.filter(F.col("reject_reason").isNotNull()).select(
        *[F.col(c) for c in raw_cols], "reject_reason", *meta)
    return clean, rejected, unknown


def deduplicate(feed: str, clean: DataFrame) -> DataFrame:
    """Keep one row per business key within each arrival day; mark the rest as duplicates."""
    key = FEEDS[feed]["key"]
    w = Window.partitionBy("dt", *key).orderBy("source_file")
    return clean.withColumn("_copy", F.row_number().over(w))


def write(df: DataFrame, kind: str, feed: str) -> None:
    (df.repartition("dt")                       # one file per day
       .write.mode("overwrite")                  # with dynamic mode: only these days are replaced
       .partitionBy("dt")
       .parquet(f"{OUTPUT[kind]}/{feed}"))


def main() -> None:
    day = sys.argv[1] if len(sys.argv) > 1 else None
    run_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    spark = start_spark()
    audits = []
    print(f"Ingesting {'arrival day ' + day if day else 'every arrival day'}\n")

    for feed in FEEDS:
        if day and not Path(f"{LANDING}/{feed}/dt={day}").exists():
            # A late or missing file: skip this feed today. Airflow raises the alert, and the
            # file is processed on the day it does arrive (dbt's 3-day lookback catches it up).
            print(f"{feed:<16} no file arrived on {day}: skipped")
            continue
        raw = read_raw(spark, feed, day).cache()
        clean, rejected, unknown = validate(feed, raw)
        marked = deduplicate(feed, clean).cache()
        final = marked.filter("_copy = 1").drop("_copy")

        write(final, "clean", feed)
        write(rejected, "quarantine", feed)

        # One audit row per arrival day: the reconciliation in numbers
        counts = (raw.groupBy(F.col("arrival_date").alias("dt"))
                     .agg(F.count("*").alias("rows_in"),
                          F.countDistinct("source_file").alias("files"))
                  .join(rejected.groupBy("dt").agg(F.count("*").alias("rows_quarantined")), "dt", "left")
                  .join(marked.groupBy("dt").agg(
                        F.sum(F.when(F.col("_copy") > 1, 1).otherwise(0)).alias("duplicates_removed"),
                        F.sum(F.when(F.col("_copy") == 1, 1).otherwise(0)).alias("rows_out")), "dt", "left")
                  .fillna(0, ["rows_quarantined", "duplicates_removed", "rows_out"])
                  .withColumn("feed", F.lit(feed))
                  .withColumn("unknown_columns", F.lit(",".join(unknown)))
                  .withColumn("run_at", F.lit(run_at).cast("timestamp"))
                  .withColumn("arrival_date", F.to_date("dt")))
        audits.append(counts)

        t = counts.agg(*[F.sum(c).alias(c) for c in
                         ["files", "rows_in", "rows_quarantined", "duplicates_removed", "rows_out"]]).first()
        balanced = t.rows_in == t.rows_quarantined + t.duplicates_removed + t.rows_out
        print(f"{feed:<16} files {t.files:>4} | in {t.rows_in:>10,} | quarantined {t.rows_quarantined:>6,}"
              f" | duplicates {t.duplicates_removed:>6,} | out {t.rows_out:>10,} | balanced: {balanced}")
        if unknown:
            print(f"{'':<16} unexpected columns logged: {', '.join(unknown)}")
        raw.unpersist()
        marked.unpersist()

    if audits:
        audit = audits[0]
        for a in audits[1:]:
            audit = audit.unionByName(a)
        write(audit.select("feed", "arrival_date", "files", "rows_in", "rows_quarantined",
                           "duplicates_removed", "rows_out", "unknown_columns", "run_at", "dt"),
              "audit", "load_audit")
    spark.stop()
    print("\nDone. Output in data/clean, data/quarantine and data/audit")


if __name__ == "__main__":
    main()
