"""Cut Walmart's M5 data down to the last 90 days for all 10 stores.

Input : data/raw/sales_train_evaluation.csv, calendar.csv, sell_prices.csv
Output: data/m5_slice/demand.parquet   one row per item, store, day
        data/m5_slice/calendar.parquet one row per day
        data/m5_slice/prices.parquet   one row per item, store, Walmart week
"""
from pathlib import Path

import pandas as pd

RAW = Path("data/raw")
OUT = Path("data/m5_slice")
DAYS = 90
ID_COLS = ["item_id", "dept_id", "cat_id", "store_id", "state_id"]


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)

    # 1. Read only the columns we need (same idea as never using SELECT * in SQL)
    header = pd.read_csv(RAW / "sales_train_evaluation.csv", nrows=0).columns
    day_cols = [c for c in header if c.startswith("d_")]
    last_days = day_cols[-DAYS:]
    sales = pd.read_csv(RAW / "sales_train_evaluation.csv", usecols=ID_COLS + last_days)
    print(f"Item-store series: {len(sales):,}")
    print(f"Days kept: {last_days[0]} to {last_days[-1]}")

    # 2. Calendar maps day codes (d_1 ... d_1941) to real dates
    calendar = pd.read_csv(RAW / "calendar.csv", parse_dates=["date"])

    # 3. Unpivot: wide day columns -> one row per item, store, day
    demand = sales.melt(id_vars=ID_COLS, var_name="d", value_name="units")
    demand = demand.merge(calendar[["d", "date", "wm_yr_wk"]], on="d", how="left")
    demand["units"] = demand["units"].astype("int32")

    # 4. Built-in checks: stop loudly if anything is wrong
    expected = len(sales) * DAYS
    assert len(demand) == expected, f"expected {expected:,} rows, got {len(demand):,}"
    assert demand["date"].notna().all(), "some day codes had no date"
    assert (demand["units"] >= 0).all(), "negative units found"

    # 5. Matching calendar days and weekly prices
    cal_slice = calendar[calendar["d"].isin(last_days)]
    prices = pd.read_csv(RAW / "sell_prices.csv")
    prices = prices[prices["wm_yr_wk"].isin(cal_slice["wm_yr_wk"].unique())]

    # 6. Save as Parquet
    demand.to_parquet(OUT / "demand.parquet", index=False)
    cal_slice.to_parquet(OUT / "calendar.parquet", index=False)
    prices.to_parquet(OUT / "prices.parquet", index=False)

    print(f"Demand rows: {len(demand):,}")
    print(f"Date range: {demand['date'].min().date()} to {demand['date'].max().date()}")
    print(f"Stores: {demand['store_id'].nunique()}   Items: {demand['item_id'].nunique():,}")
    print(f"Total units sold: {demand['units'].sum():,}")
    print(f"Price rows kept: {len(prices):,}")


if __name__ == "__main__":
    main()
