"""Append the latest dbt build's results to BigQuery (ops.dq_results).

dbt writes dbt/target/run_results.json after every build: one entry per model, seed and
test, with its status (pass, fail, error, success, skipped) and how many rows failed.
Keeping every run's results in a table gives a history of data quality over time,
which the Day 7 dashboard reads.

Usage: python scripts/store_dbt_results.py <airflow_run_id>
"""
import json
import subprocess
import sys
from pathlib import Path

RESULTS = Path("dbt/target/run_results.json")
OUT = Path("dbt/target/dq_results.ndjson")
SCHEMA = ("airflow_run_id:STRING,dbt_invocation_id:STRING,generated_at:TIMESTAMP,node_id:STRING,"
          "resource_type:STRING,status:STRING,failures:INT64,execution_seconds:FLOAT64,message:STRING")

run_id = sys.argv[1] if len(sys.argv) > 1 else "manual"
if not RESULTS.exists():
    sys.exit("No dbt/target/run_results.json yet: run dbt build first")

data = json.loads(RESULTS.read_text())
meta = data["metadata"]
rows = [{
    "airflow_run_id": run_id,
    "dbt_invocation_id": meta["invocation_id"],
    "generated_at": meta["generated_at"],
    "node_id": r["unique_id"],
    "resource_type": r["unique_id"].split(".")[0],     # model, test or seed
    "status": r["status"],
    "failures": r.get("failures"),
    "execution_seconds": round(r.get("execution_time") or 0, 3),
    "message": (r.get("message") or "")[:500],
} for r in data["results"]]
OUT.write_text("".join(json.dumps(row) + "\n" for row in rows))

tests = [r for r in rows if r["resource_type"] == "test"]
failed = [r["node_id"] for r in rows if r["status"] in ("fail", "error")]
print(f"{len(rows)} results ({len(tests)} tests), {len(failed)} failed or errored")
for node in failed:
    print(f"  FAILED: {node}")

# Append (no --replace): every run adds its rows, so the table keeps the full history
subprocess.run(["bq", "--project_id=shelftruth", "load", "--source_format=NEWLINE_DELIMITED_JSON",
                "shelftruth:ops.dq_results", str(OUT), SCHEMA], check=True)
