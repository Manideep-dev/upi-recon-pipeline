"""S5 failure test: kill the streaming job hard, several times, on a badly behaved event stream.

    1. reset, then replay with --chaos (events late, delivered twice and out of order)
    2. start the job, kill it with SIGKILL in the middle of a micro-batch, start it again; 3 times
    3. let it finish, then check that nothing was lost or stored twice, and that the final
       results still equal batch silver, batch recon, the answer key and Postgres

SIGKILL cannot be caught, so the job gets no chance to clean up: like a power cut.

THIS CLEARS THE STREAMING DATA FIRST (streaming/reset.py). Stop the streaming job before running it.
Takes a few minutes.

Run:
    docker compose exec stream python /opt/project/tests/check_stream_restart.py
Exits 1 if any check fails.
"""
import os
import signal
import subprocess
import sys
import time

from pyspark.sql import functions as F

from pipeline.spark_session import get_spark
from streaming.common import CLOCK_KEY, kafka_bootstrap, load_config
from streaming.tables import ROOT

PROJECT = "/opt/project"
# (kill after this many finished micro-batches of the run, plus this many seconds into the next one)
KILLS = [(1, 1.5), (2, 4.0), (1, 7.0)]


def run(script: str, *args: str, show: bool = False) -> bool:
    out = subprocess.run([sys.executable, f"{PROJECT}/{script}", *args], capture_output=True, text=True)
    if show or out.returncode:
        print(out.stdout.strip()[-2500:], flush=True)
    if out.returncode:
        print(out.stderr[-1500:], flush=True)
    return out.returncode == 0


def start_job(*args: str) -> subprocess.Popen:
    env = {**os.environ, "STREAM_MAX_EVENTS": "30000"}
    # A process group of its own, so the kill hits Python and the Spark JVM together.
    return subprocess.Popen([sys.executable, "-u", f"{PROJECT}/streaming/stream_job.py", *args], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, start_new_session=True)


def run_and_kill(batches: int, seconds: float) -> None:
    job, done = start_job(), 0
    for line in job.stdout:
        print("   ", line.rstrip(), flush=True)
        done += line.startswith("batch ")
        if done == batches:
            break
    time.sleep(seconds)
    os.killpg(job.pid, signal.SIGKILL)
    job.wait()
    print(f"    >>> killed {seconds}s into the next micro-batch", flush=True)


def check_bronze() -> list:
    """Every Kafka event must be in bronze exactly once."""
    spark = get_spark("check-stream-restart")
    raw = (
        spark.read.format("kafka").option("kafka.bootstrap.servers", kafka_bootstrap())
        .option("subscribe", ",".join(load_config()["topics"].values())).load()
        .where(F.col("key").cast("string") != CLOCK_KEY)
    )
    in_kafka, copies = raw.count(), raw.count() - raw.select("topic", "value").distinct().count()
    bronze = None
    for source in ("ledger", "settlement", "bank"):
        df = spark.read.format("delta").load(f"{ROOT}/bronze/{source}").select("_source_file")
        bronze = df if bronze is None else bronze.unionByName(df)
    stored, distinct = bronze.count(), bronze.distinct().count()
    revised = spark.read.format("delta").load(f"{ROOT}/gold/recon_live").where("revision > 0").count()
    spark.stop()
    return [
        ("every Kafka event is in bronze exactly once", in_kafka == stored == distinct,
         f"{in_kafka:,} in Kafka, {stored:,} in bronze, {distinct:,} distinct"),
        ("the stream really was badly behaved", copies > 0 and revised > 0,
         f"{copies:,} repeated events, {revised:,} results revised after their deadline"),
    ]


def main() -> int:
    print("1. Reset and send a chaotic replay", flush=True)
    if not (run("streaming/reset.py") and run("streaming/replayer.py", "--no-wait", "--chaos")):
        return 1
    print("2. Run the job and kill it", flush=True)
    for batches, seconds in KILLS:
        run_and_kill(batches, seconds)
    print("   Last start: finish the work", flush=True)
    job = start_job("--available-now")
    for line in job.stdout:
        print("   ", line.rstrip(), flush=True)
    checks = [("the job finishes after the kills", job.wait() == 0, "")]

    print("3. Check the results", flush=True)
    checks += check_bronze()
    for name, script in [("silver equals batch", "check_stream_silver.py"),
                         ("live recon equals batch and the answer key", "check_stream_recon.py"),
                         ("Postgres equals live recon", "check_stream_postgres.py")]:
        checks.append((name, run(f"tests/{script}"), script))
    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}{': ' + detail if detail else ''}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
