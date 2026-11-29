"""Batch-size benchmark for the NoSQL ETL tool (DAS 839).

Runs every engine at every batch size, several times, and writes one CSV row per
run (flushed immediately, so a crash or Ctrl+C loses nothing). At the end it prints
the median runtime per engine and batch size.

Run from the repository root, in the terminal where PG_USER and PG_PASSWORD are set:

    python benchmark.py                       # defaults: 4 engines, 4 batch sizes, 3 repeats
    python benchmark.py --repeats 1           # quick pass
    python benchmark.py --engines mongo pig --batch-sizes 100000 500000

Runs are ordered by repeat, then batch size, then engine, so a slow drift of the laptop
(thermal throttling, Docker caches) is spread across all engines instead of hitting one.
"""
import argparse
import csv
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

RUNTIME_RE = re.compile(r"runtime \(read -> RDBMS write\):\s*([0-9.]+)\s*s")
RECORDS_RE = re.compile(r"total_records\s*:\s*(\d+)\s+malformed:\s*(\d+)")
BATCH_RE = re.compile(r"batch_size\s*:\s*(\d+)\s+batch_count:\s*(\d+)\s+avg:\s*([0-9.]+)")
RUNID_RE = re.compile(r"run_id\s*:\s*(\S+)")
ROWS_RE = re.compile(r"result rows\s*:\s*(\d+)\s+contract check:\s*(\w+)")
STAGES_RE = re.compile(r"stage runtimes\s*:\s*(.+)")

FIELDS = ["started_utc", "engine", "batch_size", "repeat", "status", "runtime_sec",
          "wall_sec", "batch_count", "avg_batch_size", "total_records", "malformed",
          "result_rows", "contract_check", "run_id", "stages", "error"]


def one_run(engine, batch_size, repeat):
    cmd = [sys.executable, "-m", "etl", "run", "--pipeline", engine,
           "--batch-size", str(batch_size)]
    started = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    t0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                       errors="replace")
    wall = time.time() - t0
    out = p.stdout or ""
    row = {k: "" for k in FIELDS}
    row.update(started_utc=started, engine=engine, batch_size=batch_size,
               repeat=repeat, wall_sec=f"{wall:.1f}")
    m = RUNTIME_RE.search(out)
    if p.returncode != 0 or not m:
        row["status"] = "FAILED"
        tail = ((p.stderr or "") + "\n" + out).strip().splitlines()[-6:]
        row["error"] = " | ".join(tail)[:600]
        return row
    row["status"] = "ok"
    row["runtime_sec"] = m.group(1)
    if (m := RECORDS_RE.search(out)):
        row["total_records"], row["malformed"] = m.groups()
    if (m := BATCH_RE.search(out)):
        _, row["batch_count"], row["avg_batch_size"] = m.groups()
    if (m := RUNID_RE.search(out)):
        row["run_id"] = m.group(1)
    if (m := ROWS_RE.search(out)):
        row["result_rows"], row["contract_check"] = m.groups()
    if (m := STAGES_RE.search(out)):
        row["stages"] = m.group(1).strip()
    return row


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--engines", nargs="+", default=["mongo", "pig", "mapreduce", "hive"])
    ap.add_argument("--batch-sizes", nargs="+", type=int,
                    default=[10000, 100000, 500000, 1000000])
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--out", default="benchmark_results.csv")
    args = ap.parse_args()

    plan = [(r, b, e) for r in range(1, args.repeats + 1)
            for b in args.batch_sizes for e in args.engines]
    out_path = Path(args.out)
    new_file = not out_path.exists()
    results = []
    print(f"{len(plan)} runs planned; writing to {out_path}\n")
    with out_path.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        if new_file:
            w.writeheader()
        for i, (r, b, e) in enumerate(plan, 1):
            print(f"[{i}/{len(plan)}] {e:<9} batch_size={b:<8} repeat={r} ... ",
                  end="", flush=True)
            row = one_run(e, b, r)
            w.writerow(row)
            f.flush()
            results.append(row)
            if row["status"] == "ok":
                print(f"{row['runtime_sec']} s  (batches={row['batch_count']}, "
                      f"rows={row['result_rows']}, check={row['contract_check']})")
            else:
                print("FAILED:", row["error"])

    print("\nMedian runtime (s) per engine and batch size:")
    print(f"{'batch_size':>10} " + " ".join(f"{e:>10}" for e in args.engines))
    for b in args.batch_sizes:
        cells = []
        for e in args.engines:
            xs = [float(x["runtime_sec"]) for x in results
                  if x["engine"] == e and x["batch_size"] == b and x["status"] == "ok"]
            cells.append(f"{statistics.median(xs):>10.1f}" if xs else f"{'-':>10}")
        print(f"{b:>10} " + " ".join(cells))
    failed = [x for x in results if x["status"] != "ok"]
    if failed:
        print(f"\n{len(failed)} run(s) failed; see the 'error' column in {out_path}.")


if __name__ == "__main__":
    main()
