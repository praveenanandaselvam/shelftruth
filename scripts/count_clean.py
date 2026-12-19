"""Count rows in the clean Parquet output for each feed (quick, no Spark needed)."""
import pyarrow.dataset as ds

for feed in ["pos_sales", "receipts", "onhand_snapshot", "opd_picks"]:
    rows = ds.dataset(f"data/clean/{feed}", format="parquet", partitioning="hive").count_rows()
    print(f"{feed:<16} {rows:>10,}")
