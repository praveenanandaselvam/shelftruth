"""Build the dbt seed dbt/seeds/m5_calendar.csv: Walmart's M5 calendar for our 90 days.

A seed is a small, rarely-changing reference table kept in Git as a CSV; `dbt seed` loads it.
The calendar adds what the feeds don't carry: Walmart week, holidays/events and SNAP days.
"""
from pathlib import Path

import pandas as pd

OUT = Path("dbt/seeds/m5_calendar.csv")
FROM_SOURCE = ["d", "wm_yr_wk", "event_name_1", "event_type_1",
               "event_name_2", "event_type_2", "snap_CA", "snap_TX", "snap_WI"]

slice_cal = pd.read_parquet("data/m5_slice/calendar.parquet")
days = pd.to_datetime(slice_cal["date"])
start, end = days.min(), days.max()

# Prefer Kaggle's original calendar.csv (it has the events and SNAP flags)
originals = sorted(Path("data").rglob("calendar.csv"))
cal = pd.read_csv(originals[0]) if originals else slice_cal.copy()
print(f"Source: {originals[0] if originals else 'data/m5_slice/calendar.parquet'}")

cal["date"] = pd.to_datetime(cal["date"])
cal = cal[(cal["date"] >= start) & (cal["date"] <= end)].sort_values("date").reset_index(drop=True)
for col in FROM_SOURCE:
    if col not in cal.columns:
        print(f"  warning: {col} not in the source, left empty")
        cal[col] = pd.NA

out = pd.DataFrame({
    "date": cal["date"].dt.strftime("%Y-%m-%d"),
    "d": cal["d"],
    "wm_yr_wk": cal["wm_yr_wk"],
    "weekday": cal["date"].dt.day_name(),
    "wday": (cal["date"].dt.dayofweek + 2) % 7 + 1,  # Walmart weeks start Saturday: Sat=1 ... Fri=7
    "month": cal["date"].dt.month,
    "year": cal["date"].dt.year,
    **{c: cal[c] for c in FROM_SOURCE[2:]},
})
for c in ["snap_CA", "snap_TX", "snap_WI"]:
    out[c] = out[c].fillna(0).astype(int)

assert len(out) == len(slice_cal) == 90, f"expected 90 days, got {len(out)}"
assert out["date"].is_unique
OUT.parent.mkdir(parents=True, exist_ok=True)
out.to_csv(OUT, index=False)
print(f"Wrote {OUT}: {len(out)} days, {out['date'].iloc[0]} to {out['date'].iloc[-1]}")
print("Events in this window:")
ev = out.dropna(subset=["event_name_1"])
print(ev[["date", "weekday", "event_name_1", "event_type_1"]].to_string(index=False) if len(ev) else "  (none)")
