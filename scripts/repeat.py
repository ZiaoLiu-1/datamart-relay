"""Repeat the controlled run. Keep every successful raw report for review.

Uses Python 3.10+ and Go, no external Python dependencies. From project root:
python3 scripts/repeat.py --output .local/trials
python3 scripts/repeat.py --output .local/trials --summarize
"""
import argparse
import hashlib
import json
from pathlib import Path
import statistics
import subprocess
import sys


def summarize(paths):
    runs = []
    signature = None
    for path in paths:
        raw = path.read_bytes()
        doc = json.loads(raw)
        rec = doc["recovery"]
        tx = doc["transactions"]
        spec = [doc[key] for key in ("go", "franz_go", "platform", "partitions",
                "brokers", "replication_factor", "configured_gap_ms", "as_of")]
        spec.append([row["sha256"] for row in doc["events"]])
        if signature is None:
            signature = spec
        conditions = (
            spec == signature, doc["verified"], doc["brokers"] == 3,
            doc["partitions"] == 1, doc["replication_factor"] == 3,
            doc["configured_gap_ms"] == 300, doc["deliveries"] == 9,
            doc["unique_messages"] == 8, doc["duplicates"] == 1,
            doc["mismatches"] == doc["missing"] == 0,
            doc["expected"] == doc["resumed"] == doc["rebuilt"] == doc["baseline"] == ["B", "G"],
            doc["legacy_extras"] == ["E", "U"],
            rec["committed_offset"] == rec["resumed_offset"] == 3,
            rec["target_offset"] == 8, rec["backlog"] == 5,
            0 < rec["catch_up_ms"] <= rec["caught_up_ms"], rec["offline_ms"] > 0,
            tx["before_abort_offset"] == tx["after_abort_offset"] == tx["reprocessed_offset"] == 5,
            tx["final_offset"] == 9,
            tx["aborted_output_offset"] not in tx["read_committed_offsets"],
            tx["aborted_output_offset"] in tx["read_uncommitted_offsets"],
            all(doc["read_offsets"][reader] == list(range(9))
                for reader in ("baseline", "resumed", "legacy", "rebuilt")),
        )
        if not all(conditions):
            raise ValueError(f"{path} failed the repeatability checks")
        runs.append(dict(recorded_at=doc["recorded_at"], offline_ms=rec["offline_ms"],
                         catch_up_ms=rec["catch_up_ms"], sha256=hashlib.sha256(raw).hexdigest()))
    if len({r["sha256"] for r in runs}) != len(runs):
        raise ValueError("duplicate run")
    times = [r["catch_up_ms"] for r in runs]
    return dict(scenario="One host, three brokers. Controlled restart with five waiting synthetic CAP deliveries. Fixed 300 ms gap setting.",
                timing="From restoring state and opening the reader through processing and committing the backlog. Excludes the offline interval.",
                verified_runs=len(runs), min_ms=min(times), median_ms=statistics.median(times), max_ms=max(times), runs=runs)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--summarize", action="store_true", help="check an existing set of 20 reports")
    args = parser.parse_args()
    root = args.output
    paths = [root / f"run-{i}.json" for i in range(1, 21)]
    if not args.summarize:
        root.mkdir(parents=True, exist_ok=False)
        exe = root / "replay"
        subprocess.run(["go", "build", "-o", exe, "./cmd/replay"], check=True)
        for path in paths:
            subprocess.run([exe.resolve(), "-out", path], check=True, timeout=120)
            print(f"verified {path.name}", file=sys.stderr)
    print(json.dumps(summarize(paths), indent=2))


if __name__ == "__main__":
    main()
