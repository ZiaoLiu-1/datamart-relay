"""Validate and summarize local relay benchmarks using only saved run data.

python3 scripts/bench_summary.py OUTPUT_DIR [--compare BASELINE_DIR]
"""
import argparse
import csv
from decimal import Decimal, InvalidOperation
import hashlib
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
HARDWARE = "os arch cpus model cpu memory_bytes vm_cpus vm_memory_bytes".split()
SETTINGS = ("go franz_go gomaxprocs images docker partitions replication_factor min_isr "
            "acks compression warmup stations per_station pcg_seed").split()
LIMIT_FIELDS = ("vm_cpus vm_memory_bytes cpu_nanos cpu_period_us cpu_quota_us cpu_shares "
                "cpuset memory_limit_bytes memory_reservation_bytes memory_swap_limit_bytes "
                "effective_memory_limit_bytes blkio_weight writable_layer_size_limit "
                "blkio_readbps blkio_writebps blkio_readiops blkio_writeiops").split()


def validate_rates(values, mode):
    # Go writes unrounded float64s. This tolerance admits rounding but
    # easily distinguishes the 199,999 intervals from 200,000 messages.
    tolerance = Decimal("1e-9")
    intervals = ROWS - 1
    elapsed = values.pop("elapsed_s")
    if not 0 < elapsed <= values["drain_s"]:
        raise ValueError("elapsed_s outside the drain interval")
    rate = intervals / elapsed
    expected = {"msg_s": rate, "MB_s": rate * values["body_bytes"] / 1_000_000}
    if mode == "noop":
        expected["amqp_msg_s"] = rate
    # Kafka runs time producer callbacks separately. The AMQP interval
    # isn't logged directly, but it must fit inside the entire drain.
    if values["amqp_msg_s"] * values["drain_s"] < intervals * (1 - tolerance):
        raise ValueError("AMQP acknowledgment span exceeds drain_s")
    for key, target in expected.items():
        if abs(values[key] - target) > tolerance * target:
            raise ValueError(f"{key} inconsistent with elapsed_s and input")


def metrics(row):
    values = {}
    if (row["ready_before"], row["ready_after"], row["ack_count"]) != (str(ROWS), "0", str(ROWS)):
        raise ValueError("incomplete AMQP drain")
    for key in (*METRICS, "elapsed_s"):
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
    validate_rates(values, row["mode"])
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
        missing = {"run_id", "round", *KEY, "ready_before", "ready_after", "ack_count",
                   "input_sha256", "elapsed_s", *METRICS} - set(fields)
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
                digest = row["input_sha256"].lower()
                if not re.fullmatch("[0-9a-f]{64}", digest):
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
    return summaries, identities.pop(), ids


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
        linger = row["linger_ms"] if row["mode"] == "kafka" else "—"
        lines.append(
            f"| {row['mode']} | {row['limit']} | {linger} | "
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


def environment(directory):
    path = directory / "environment.json"
    env = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(env, dict):
        raise ValueError(f"{path}: expected an object")
    hardware = HARDWARE + (["disk", "disk_bytes"] if env.get("os") == "Darwin" else [])
    for key in hardware + SETTINGS:
        if env.get(key) in (None, "", []):
            raise ValueError(f"{path}: missing {key}")
    # bench.py includes VM memory in the public fingerprint. Check each
    # report against its own fingerprint before comparing the fields.
    encoded = json.dumps({k: env[k] for k in hardware}, sort_keys=True).encode()
    if env.get("machine_id") != hashlib.sha256(encoded).hexdigest()[:12]:
        raise ValueError(f"{path}: invalid hardware fingerprint")
    if not isinstance(env["images"], list) or not all(isinstance(v, str) for v in env["images"]):
        raise ValueError(f"{path}: invalid images")
    env["images"] = sorted(env["images"])
    return {k: env[k] for k in [*hardware, *SETTINGS]}


def limits(directory):
    path = directory / "limits.csv"
    services = {}
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        for row in reader:
            service = row.get("service")
            if service in services or None in row or any(
                row.get(k) is None or (k != "cpuset" and not row[k]) for k in LIMIT_FIELDS
            ):
                raise ValueError(f"{path}:{reader.line_num}: duplicate service or invalid limits")
            services[service] = {k: row[k] for k in LIMIT_FIELDS}
    if set(services) != {"k1", "k2", "k3", "queue"}:
        raise ValueError(f"{path}: expected three brokers and queue")
    return services


def check_environment(current, baseline):
    def settings(directory):
        return {"environment": environment(directory), **limits(directory)}

    a, b = settings(current), settings(baseline)
    for section in a:
        for key, value in a[section].items():
            other = b[section].get(key)
            # VM-reported byte totals may change slightly after a restart.
            # Host RAM and every explicit container quota remain exact.
            if key in ("vm_memory_bytes", "effective_memory_limit_bytes"):
                if int(other) > 0 and abs(int(value) - int(other)) * 100 <= int(other):
                    continue
            elif value == other:
                continue
            raise ValueError(f"{section}.{key} differs from baseline")


def resource_totals(directory, ids):
    # Start/end counter differences cover the whole interval, including
    # the final fractional second. Memory peaks are sampled lower bounds.
    groups = {(run, service): [] for run in sorted(ids) for service in limits(directory)}
    with (directory/"resources.csv").open(encoding="utf-8", newline="") as source:
        for row in csv.DictReader(source, strict=True):
            key = row["run_id"], row["service"]
            if key not in groups:
                raise ValueError(f"unexpected resource sample {key}")
            groups[key].append(row)

    totals = []
    for (run, service), samples in groups.items():
        if len(samples) < 2 or samples[0]["sample"] != "start" or samples[-1]["sample"] != "end":
            raise ValueError(f"incomplete resource interval for {run}/{service}")
        if any(s["sample"] != "tick" for s in samples[1:-1]):
            raise ValueError(f"repeated resource interval for {run}/{service}")

        def delta(field):
            first, last = samples[0][field], samples[-1][field]
            if first == "" or last == "":
                return ""  # The engine may not report block I/O.
            value = int(last) - int(first)
            if value < 0:
                raise ValueError(f"counter reset for {run}/{service}: {field}")
            return value

        cores = int(samples[-1]["online_cpus"])
        cpu = 100 * cores * delta("cpu_ns") / delta("system_cpu_ns")
        peak = max((int(s["working_set_bytes"]) for s in samples if s["working_set_bytes"]), default="")
        totals.append(dict(run_id=run, service=service, samples=len(samples),
                           mean_cpu_percent=round(cpu, 4),
                           peak_memory_bytes=max(int(s["memory_bytes"]) for s in samples),
                           peak_working_set_bytes=peak, block_read_bytes=delta("block_read_bytes"),
                           block_write_bytes=delta("block_write_bytes")))
    return totals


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
        rows, identity, ids = summarize(out)
        resources = resource_totals(out, ids)
        if args.compare:
            baseline, other, _ = summarize(args.compare)
            check_environment(out, args.compare)
            if identity != other:
                raise ValueError("body_bytes or input_sha256 differs from baseline")
        write_csv(out / "summary.csv", rows)
        write_csv(out / "resources_by_run.csv", resources)
        (out / "summary.md").write_text(markdown(rows), encoding="utf-8")
        if args.compare:
            report = compare(rows, baseline)
            write_csv(out / "comparison.csv", report)
            if any(not row["passed"] for row in report):
                print("Median throughput differs by more than 20% (see comparison.csv)", file=sys.stderr)
                return 1
    except (OSError, ValueError, TypeError, KeyError, csv.Error, ArithmeticError) as error:
        parser.error(str(error))
    return 0


if __name__ == "__main__":
    sys.exit(main())
