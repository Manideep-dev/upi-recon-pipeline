"""Run the whole pipeline end to end and time every step (used for D8 metrics).

Runs the same scripts, in the same order, as the Airflow DAGs, each in its own
process (its own Spark session), and writes the timings to a JSON file.

    generate (optional) -> bronze x3 -> silver x3 -> quality gate -> recon -> summary -> Postgres

Run:
    docker compose exec airflow-scheduler python /opt/project/pipeline/run_all.py \
        --start-date 2026-11-01 --end-date 2026-11-07 --generate --label baseline_1m
"""
import argparse
import json
import os
import subprocess
import sys
import time
from datetime import date, datetime, timedelta

from generator.common import load_config
from pipeline.recon.reconcile import load_rules

ROOT = "/opt/project"
METRICS_DIR = os.path.join(ROOT, "docs", "metrics")


def steps(start: date, end: date, generate: bool) -> list:
    lag = load_rules()["settlement_lag_days"]
    cfg = load_config()["downstream"]
    led = f"--start-date {start} --end-date {end}"
    # Settlement/bank files: every date the generator wrote (late rows land up to lag + late_extra_days_max later).
    cyc = f"--start-date {start + timedelta(days=lag)} --end-date {end + timedelta(days=lag + cfg['late_extra_days_max'])}"
    out = []
    if generate:
        out += [("generate_ledger", "generator/generate_ledger.py", ""),
                ("generate_downstream", "generator/generate_downstream.py", "")]
    out += [
        ("bronze_ledger", "pipeline/bronze/ingest.py", f"--source ledger {led}"),
        ("bronze_settlement", "pipeline/bronze/ingest.py", f"--source settlement {cyc}"),
        ("bronze_bank", "pipeline/bronze/ingest.py", f"--source bank {cyc}"),
        ("silver_ledger", "pipeline/silver/transform.py", f"--source ledger {led}"),
        ("silver_settlement", "pipeline/silver/transform.py", f"--source settlement {cyc}"),
        ("silver_bank", "pipeline/silver/transform.py", f"--source bank {cyc}"),
        ("quality_gate", "pipeline/silver/dq_gate.py", led),
        ("reconcile", "pipeline/recon/reconcile.py", led),
        ("merchant_summary", "pipeline/gold/merchant_summary.py", led),
        ("load_postgres", "pipeline/serving/load_postgres.py", led),
    ]
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description="Run and time the full pipeline.")
    parser.add_argument("--start-date", required=True, type=date.fromisoformat)
    parser.add_argument("--end-date", required=True, type=date.fromisoformat)
    parser.add_argument("--generate", action="store_true", help="also regenerate the synthetic files first")
    parser.add_argument("--label", default="run", help="name for the metrics file")
    args = parser.parse_args()

    timings, t_all = [], time.time()
    for name, script, script_args in steps(args.start_date, args.end_date, args.generate):
        t0 = time.time()
        cmd = f"python {ROOT}/{script} {script_args}"
        proc = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        secs = round(time.time() - t0, 1)
        timings.append({"step": name, "seconds": secs, "ok": proc.returncode == 0})
        print(f"{'OK  ' if proc.returncode == 0 else 'FAIL'} {name:<20} {secs:>7.1f}s", flush=True)
        if proc.returncode != 0:
            print(proc.stdout[-2000:], proc.stderr[-3000:], sep="\n")
            break

    total = round(time.time() - t_all, 1)
    ok = all(t["ok"] for t in timings)
    result = {
        "label": args.label,
        "rows": load_config()["ledger"]["total_rows"],
        "start_date": str(args.start_date),
        "end_date": str(args.end_date),
        "spark_driver_memory": os.environ.get("SPARK_DRIVER_MEMORY", "2g"),
        "finished_at": datetime.now().isoformat(timespec="seconds"),
        "total_seconds": total,
        "ok": ok,
        "steps": timings,
    }
    os.makedirs(METRICS_DIR, exist_ok=True)
    path = os.path.join(METRICS_DIR, f"{args.label}.json")
    with open(path, "w") as f:
        json.dump(result, f, indent=2)
    print(f"\n{'Pipeline OK' if ok else 'Pipeline FAILED'}: {total:.1f}s end to end -> {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
