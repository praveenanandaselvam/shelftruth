"""ShelfTruth store-feed simulator.

Turns Walmart's real M5 demand into the four daily feeds a store would send,
with problems planted on purpose so the pipeline can be tested and scored.

Feeds (one file per feed per day):
  pos_sales        CSV         units sold in the store
  receipts         CSV         deliveries received
  onhand_snapshot  CSV         what the SYSTEM thinks is on hand at close
  opd_picks        JSON lines  online order picks: PICKED, NIL_PICK or SUBSTITUTED

Planted on purpose:
  phantom stock   shelf stock vanishes while the system keeps counting it
  feed defects    duplicate rows, bad rows, late files, a schema change,
                  two timestamp formats

Output:
  data/landing/<feed>/dt=<arrival date>/<feed>_<business date>.<csv|json>
  data/ground_truth/phantom_events.csv    the answer key (the pipeline never reads it)
  data/ground_truth/planted_defects.json  what was broken on purpose
"""
import json
import shutil
from pathlib import Path

import numpy as np
import pandas as pd

SLICE = Path("data/m5_slice")
LANDING = Path("data/landing")
TRUTH = Path("data/ground_truth")

SEED = 42                       # same seed = same files every run (reproducible)
LEAD_TIME_DAYS = 2              # an order arrives 2 days after it is placed
CASE_PACK = 6                   # deliveries come in cases of 6
ONLINE_SHARE = 0.10             # 10% of demand arrives as online orders
SUBSTITUTE_SHARE = 0.30         # 30% of not-found online lines get a substitute
PHANTOM_SHARE = 0.02            # 2% of item-stores get a phantom event
PHANTOM_MIN_DAILY_DEMAND = 0.2  # only items that actually sell can go phantom
PHANTOM_DAY_RANGE = (15, 76)    # phantoms happen between day 15 and day 75
NOISE_SHRINK_PROB = 0.002       # small everyday losses: 1 unit, unrecorded
DUPLICATE_RATE = 0.01           # 1% of POS rows sent twice
BAD_ROW_RATE = 0.002            # 0.2% of POS rows broken
LATE_PICK_DAYS = (20, 50, 70)   # these days' pick files arrive late...
LATE_BY_DAYS = 2                # ...by 2 days
DRIFT_FROM_DAY = 45             # picks rename qty -> quantity and add substitute_item_id
ISO_FORMAT_STATES = ("CA", "WI")  # TX stores send US-style timestamps instead


def load_inputs():
    demand = pd.read_parquet(SLICE / "demand.parquet")
    prices = pd.read_parquet(SLICE / "prices.parquet")

    # One row per item-store, one column per day (a matrix is fast to simulate)
    wide = demand.pivot(index=["store_id", "item_id"], columns="date", values="units")
    dates = pd.DatetimeIndex(wide.columns)
    units = wide.to_numpy(dtype=np.int64)
    keys = wide.index.to_frame(index=False)

    # Price for every item-store on every day (prices change weekly)
    week_of_day = demand.drop_duplicates("date").set_index("date")["wm_yr_wk"]
    price_wide = prices.pivot_table(index=["store_id", "item_id"], columns="wm_yr_wk",
                                    values="sell_price").reindex(wide.index)
    price = np.column_stack([
        price_wide[week_of_day[d]].to_numpy() if week_of_day[d] in price_wide.columns
        else np.full(len(keys), np.nan)
        for d in dates
    ])
    return keys, dates, units, price


def picked_at(rng, day, n, states):
    """Random pick times between 8 AM and 8 PM, in two formats depending on the state."""
    seconds = rng.integers(8 * 3600, 20 * 3600, size=n)
    ts = pd.Timestamp(day) + pd.to_timedelta(seconds, unit="s")
    iso = ts.strftime("%Y-%m-%dT%H:%M:%S")
    us = ts.strftime("%m/%d/%Y %I:%M:%S %p")
    return np.where(np.isin(states, ISO_FORMAT_STATES), iso, us)


def write(df, feed, business_day, arrival_day, kind):
    folder = LANDING / feed / f"dt={arrival_day:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{feed}_{business_day:%Y-%m-%d}.{kind}"
    if kind == "csv":
        df.to_csv(path, index=False)
    else:
        with open(path, "w") as f:
            clean = df.astype(object).where(df.notna(), None)   # missing -> JSON null
            for record in clean.to_dict("records"):
                f.write(json.dumps(record) + "\n")


def main():
    rng = np.random.default_rng(SEED)
    keys, dates, demand, price = load_inputs()
    n, n_days = demand.shape
    store = keys["store_id"].to_numpy()
    item = keys["item_id"].to_numpy()
    state = np.array([s[:2] for s in store])
    print(f"Simulating {n:,} item-stores over {n_days} days ({dates[0]:%Y-%m-%d} to {dates[-1]:%Y-%m-%d})")

    # Start clean so a re-run gives exactly the same files (idempotent)
    for folder in (LANDING, TRUTH):
        shutil.rmtree(folder, ignore_errors=True)
    TRUTH.mkdir(parents=True)

    # Replenishment settings from each item's average daily demand
    avg = demand.mean(axis=1)
    reorder_point = np.ceil(avg * (LEAD_TIME_DAYS + 2)).astype(int) + 1
    order_up_to = np.ceil(avg * 10).astype(int) + 3

    true_oh = order_up_to.copy()   # what is really on the shelf
    sys_oh = order_up_to.copy()    # what the system believes
    arrivals = np.zeros((n, n_days + LEAD_TIME_DAYS + 1), dtype=np.int64)

    # Choose which item-stores will go phantom, and from which day
    eligible = np.flatnonzero(avg >= PHANTOM_MIN_DAILY_DEMAND)
    chosen = rng.choice(eligible, size=round(PHANTOM_SHARE * n), replace=False)
    phantom_day = np.full(n, -1)
    phantom_day[chosen] = rng.integers(*PHANTOM_DAY_RANGE, size=len(chosen))
    phantom_pending = phantom_day >= 0

    events, counts = [], {"pos_duplicate_rows": 0, "pos_bad_rows": 0, "noise_shrink_units": 0}
    late_files, totals = [], {"pos": 0, "receipts": 0, "onhand": 0, "picks": 0, "not_found": 0}

    for t, day in enumerate(dates):
        # 1. Deliveries ordered 2 days ago arrive (system and shelf both go up)
        received = arrivals[:, t]
        true_oh += received
        sys_oh += received
        r_idx = np.flatnonzero(received > 0)
        receipts = pd.DataFrame({
            "receipt_id": [f"R{day:%Y%m%d}-{i:06d}" for i in range(len(r_idx))],
            "business_date": f"{day:%Y-%m-%d}",
            "store_id": store[r_idx], "item_id": item[r_idx],
            "qty_received": received[r_idx],
        })

        # 2. Phantom events: the shelf empties, the system is never told.
        #    Only when nothing is on the way and the system count is above the
        #    reorder point, so no delivery ever comes to refill the shelf.
        in_transit = arrivals[:, t + 1:t + 1 + LEAD_TIME_DAYS].sum(axis=1)
        fire = (phantom_pending & (t >= phantom_day) & (true_oh > 0)
                & (in_transit == 0) & (sys_oh > reorder_point))
        for i in np.flatnonzero(fire):
            events.append({"store_id": store[i], "item_id": item[i],
                           "event_date": f"{day:%Y-%m-%d}", "units_vanished": int(true_oh[i]),
                           "system_on_hand_at_event": int(sys_oh[i]),
                           "avg_daily_demand": round(float(avg[i]), 3)})
        true_oh[fire] = 0
        phantom_pending &= ~fire

        # 3. Everyday small losses (1 unit, unrecorded): realistic noise
        noise = (rng.random(n) < NOISE_SHRINK_PROB) & (true_oh > 0)
        true_oh[noise] -= 1
        counts["noise_shrink_units"] += int(noise.sum())

        # 4. Demand: real M5 units, split between the store and online orders
        online = rng.binomial(demand[:, t], ONLINE_SHARE)
        in_store = demand[:, t] - online
        sold = np.minimum(in_store, true_oh)      # you can't sell what isn't there
        true_oh -= sold
        sys_oh -= sold

        # 5. Online picks: found only if it is really on the shelf
        l_idx = np.flatnonzero(online > 0)
        qty = online[l_idx]
        found = true_oh[l_idx] >= qty
        true_oh[l_idx[found]] -= qty[found]
        sys_oh[l_idx[found]] -= qty[found]
        sub = rng.random(len(l_idx)) < SUBSTITUTE_SHARE
        status = np.where(found, "PICKED", np.where(sub, "SUBSTITUTED", "NIL_PICK"))
        totals["not_found"] += int((~found).sum())

        # 6. Replenishment uses the SYSTEM count, so phantom items never reorder
        on_order = arrivals[:, t + 1:t + 1 + LEAD_TIME_DAYS].sum(axis=1)
        position = sys_oh + on_order
        need = position <= reorder_point
        order_qty = np.ceil((order_up_to - position) / CASE_PACK).astype(int) * CASE_PACK
        arrivals[need, t + LEAD_TIME_DAYS] += np.maximum(order_qty[need], CASE_PACK)

        # ---- Write the four feeds for this day ----
        # POS sales: only rows with a sale, then plant duplicates and bad rows
        s_idx = np.flatnonzero(sold > 0)
        pos = pd.DataFrame({
            "business_date": f"{day:%Y-%m-%d}",
            "store_id": store[s_idx], "item_id": item[s_idx],
            "units_sold": sold[s_idx], "unit_price": np.round(price[s_idx, t], 2),
        })
        bad = pos.sample(frac=BAD_ROW_RATE, random_state=SEED + 1000 + t).copy()
        dups = pos.drop(bad.index).sample(frac=DUPLICATE_RATE, random_state=SEED + t)
        half = len(bad) // 2
        bad.iloc[:half, bad.columns.get_loc("item_id")] = ""
        bad.iloc[half:, bad.columns.get_loc("units_sold")] *= -1
        pos = pd.concat([pos.drop(bad.index), bad, dups]).sort_values(["store_id", "item_id"])
        counts["pos_duplicate_rows"] += len(dups)
        counts["pos_bad_rows"] += len(bad)

        onhand = pd.DataFrame({"business_date": f"{day:%Y-%m-%d}", "store_id": store,
                               "item_id": item, "on_hand_qty": sys_oh})

        qty_col = "quantity" if t >= DRIFT_FROM_DAY else "qty"
        line_no = np.arange(len(l_idx))
        picks = pd.DataFrame({
            "pick_id": [f"P{day:%Y%m%d}-{k:06d}" for k in line_no],
            "order_id": [f"{store[i]}-{day:%Y%m%d}-{k // 4:05d}" for k, i in zip(line_no, l_idx)],
            "store_id": store[l_idx], "item_id": item[l_idx], qty_col: qty,
            "pick_status": status,
            "picked_at": picked_at(rng, day, len(l_idx), state[l_idx]),
        })
        if t >= DRIFT_FROM_DAY:
            picks["substitute_item_id"] = np.where(
                status == "SUBSTITUTED", rng.choice(item, size=len(l_idx)), None)

        pick_arrival = day + pd.Timedelta(days=LATE_BY_DAYS) if t in LATE_PICK_DAYS else day
        if t in LATE_PICK_DAYS:
            late_files.append({"business_date": f"{day:%Y-%m-%d}", "arrives": f"{pick_arrival:%Y-%m-%d}"})

        write(pos, "pos_sales", day, day, "csv")
        write(receipts, "receipts", day, day, "csv")
        write(onhand, "onhand_snapshot", day, day, "csv")
        write(picks, "opd_picks", day, pick_arrival, "json")
        totals["pos"] += len(pos)
        totals["receipts"] += len(receipts)
        totals["onhand"] += len(onhand)
        totals["picks"] += len(picks)

    # ---- The answer key and the defect log ----
    pd.DataFrame(events).to_csv(TRUTH / "phantom_events.csv", index=False)
    defects = {**counts, "late_pick_files": late_files,
               "schema_drift_from": f"{dates[DRIFT_FROM_DAY]:%Y-%m-%d}",
               "phantom_events": len(events)}
    (TRUTH / "planted_defects.json").write_text(json.dumps(defects, indent=2))

    files = len(list(LANDING.rglob("*.*")))
    print(f"Files written:        {files}")
    print(f"POS rows:             {totals['pos']:,}")
    print(f"Receipt rows:         {totals['receipts']:,}")
    print(f"On-hand rows:         {totals['onhand']:,}")
    print(f"Pick rows:            {totals['picks']:,}  (not found: {totals['not_found']:,})")
    print(f"Phantom events:       {len(events):,}")
    print(f"Planted duplicates:   {counts['pos_duplicate_rows']:,}")
    print(f"Planted bad rows:     {counts['pos_bad_rows']:,}")
    print(f"Late pick files:      {[f['business_date'] for f in late_files]}")
    print(f"Schema change from:   {defects['schema_drift_from']}")


if __name__ == "__main__":
    main()
