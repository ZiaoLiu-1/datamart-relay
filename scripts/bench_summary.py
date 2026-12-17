"""Validate and summarize local relay benchmarks using only saved run data.

python3 scripts/bench_summary.py OUTPUT_DIR [--compare BASELINE_DIR]
"""
import argparse
import csv
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import re
from statistics import median
import sys

ROWS = 200_000
ROUNDS = (1, 2, 3)
LIMITS = (16, 128, 512)
LINGERS = (0, 10)
KEY = ("mode", "limit", "linger_ms")
KAFKA = ("kafka_p50_ms", "kafka_p95_ms", "kafka_p99_ms")
BRIDGE = ("bridge_p50_ms", "bridge_p95_ms", "bridge_p99_ms")
VERIFY = ("matched", "missing", "duplicates", "unexpected")
METRICS = ("rows", "body_bytes", "msg_s", "amqp_msg_s", "MB_s", "fenced_s", *KAFKA, *BRIDGE, "drain_s", *VERIFY)
GROUPS = [("kafka", limit, linger) for limit in LIMITS for linger in LINGERS]
GROUPS += [("noop", limit, 0) for limit in LIMITS]


def metrics(row):
    values = {}
    if (row["ready_before"], row["ready_after"], row["ack_count"]) != (str(ROWS), "0", str(ROWS)):
        raise ValueError("incomplete AMQP drain")
    for key in METRICS:
        field = row[key]
        if row["mode"] == "noop" and key in (*KAFKA, *VERIFY):
            if field:
                raise ValueError(f"noop requires a blank {key}")
            continue
        try:
            value = Decimal(field)
        except InvalidOperation:
            raise ValueError(f"invalid {key}") from None
        if not value.is_finite() or value < 0:
            raise ValueError(f"invalid {key}")
        if key in ("rows", "body_bytes", *VERIFY) and value != value.to_integral_value():
            raise ValueError(f"non-integral {key}")
        values[key] = value
    if values["rows"] != ROWS or min(values[k] for k in ("body_bytes", "msg_s", "MB_s")) <= 0:
        raise ValueError("expected 200000 messages, positive body size and positive throughput")
    if values["fenced_s"] < values["drain_s"] or min(values["amqp_msg_s"], values["drain_s"]) <= 0:
        raise ValueError("invalid AMQP confirmation interval")
    if row["mode"] == "kafka" and tuple(values[k] for k in VERIFY) != (ROWS, 0, 0, 0):
        raise ValueError("independent Kafka verification failed")
    for p50, p95, p99 in (BRIDGE, KAFKA):
        if p50 in values and not values[p50] <= values[p95] <= values[p99]:
            raise ValueError(f"inconsistent {p50}, {p95}, {p99}")
    return values


def summarize(directory):
    path = directory / "runs.csv"
    runs = {key: {} for key in GROUPS}
    identities, ids = set(), set()
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        fields = reader.fieldnames or []
        missing = {"run_id", "round", *KEY, "ready_before", "ready_after", "ack_count", *METRICS} - set(fields)
        if missing or len(fields) != len(set(fields)):
            raise ValueError(f"{path}: missing or duplicate columns {sorted(missing)}")
        for row in reader:
            try:
                if None in row or None in row.values():
                    raise ValueError("wrong field count")
                row = {name: value.strip() for name, value in row.items()}
                key = row["mode"], int(row["limit"]), int(row["linger_ms"])
                number = int(row["round"])
                if key not in runs or number not in ROUNDS or number in runs[key]:
                    raise ValueError("invalid or repeated matrix entry")
                if not row["run_id"] or row["run_id"] in ids:
                    raise ValueError("empty or duplicate run ID")
                ids.add(row["run_id"])
                values = metrics(row)
                digest = row.get("input_sha256", "").lower()
                if "input_sha256" in row and not re.fullmatch("[0-9a-f]{64}", digest):
                    raise ValueError("invalid input_sha256")
                identities.add((values["body_bytes"], digest))
                runs[key][number] = values
            except ValueError as error:
                raise ValueError(f"{path}:{reader.line_num}: {error}") from None
    for key, group in runs.items():
        if set(group) != set(ROUNDS):
            raise ValueError(f"{path}: missing rounds for {key}")
    if len(identities) != 1:
        raise ValueError(f"{path}: body size or input changed across runs")
    summaries = []
    for key, group in runs.items():
        result = dict(zip(KEY, key), rounds=len(group))
        for name in METRICS:
            samples = [run[name] for run in group.values() if name in run]
            for stat, fn in (("median", median), ("min", min), ("max", max)):
                result[f"{name}_{stat}"] = fn(samples) if samples else ""
        summaries.append(result)
    return summaries, identities.pop()


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def markdown(rows):
    def latency(row, keys):
        if row[keys[0]+"_median"] == "":
            return "—"
        return " / ".join(f"{row[k+'_median']:.3f}" for k in keys)

    lines = [
        "Each setting ran three times with 200,000 messages per run. Values are medians "
        "of the three runs. Brackets show the minimum and maximum throughput.",
        "",
        "| Mode | In flight | Linger (ms) | Messages/s [range] | MB/s | Kafka p50 / p95 / p99 (ms) | Bridge p50 / p95 / p99 (ms) | Drain (s) |",
        "|:--|--:|--:|--:|--:|--:|--:|--:|",
    ]
    for row in rows:
        lines.append(
            f"| {row['mode']} | {row['limit']} | {row['linger_ms']} | "
            f"{row['msg_s_median']:,.0f} [{row['msg_s_min']:,.0f}–{row['msg_s_max']:,.0f}] | "
            f"{row['MB_s_median']:.3f} | {latency(row, KAFKA)} | {latency(row, BRIDGE)} | "
            f"{row['drain_s_median']:.3f} |"
        )
    lines += [
        "",
        "The independent reader found 200,000 matching bodies and keys per Kafka run, with no missing, duplicate or unexpected records. "
        "Kafka throughput spans the first to the last producer acknowledgment. "
        "The noop control measures throughput from the first to the last AMQP acknowledgment "
        "and does not write to Kafka.",
    ]
    return "\n".join(lines) + "\n"


def machine_id(directory):
    path = directory / "environment.json"
    env = json.loads(path.read_text(encoding="utf-8"))
    machine = env.get("machine_id") if isinstance(env, dict) else None
    if not isinstance(machine, str) or not machine.strip():
        raise ValueError(f"{path}: machine_id required for comparison")
    return machine.strip()


def compare(current, baseline):
    results = []
    for row, old in zip(current, baseline, strict=True):
        now, before = row["msg_s_median"], old["msg_s_median"]
        difference = abs(now - before) * 100
        result = {key: row[key] for key in KEY}
        result.update(baseline_msg_s=before, current_msg_s=now,
                      error_pct=difference / before, passed=difference <= 20 * before)
        results.append(result)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--compare", metavar="BASELINE_DIR", type=Path)
    args = parser.parse_args()
    out = args.output_dir
    try:
        rows, identity = summarize(out)
        if args.compare:
            baseline, other = summarize(args.compare)
            if machine_id(out) != machine_id(args.compare):
                raise ValueError("machine_id differs from baseline")
            if identity != other:
                raise ValueError("body_bytes or input_sha256 differs from baseline")
        write_csv(out / "summary.csv", rows)
        (out / "summary.md").write_text(markdown(rows), encoding="utf-8")
        if args.compare:
            report = compare(rows, baseline)
            write_csv(out / "comparison.csv", report)
            if any(not row["passed"] for row in report):
                print("Median throughput differs by more than 20% (see comparison.csv)", file=sys.stderr)
                return 1
    except (OSError, ValueError, csv.Error, ArithmeticError) as error:
        parser.error(str(error))
    return 0


if __name__ == "__main__":
    sys.exit(main())
