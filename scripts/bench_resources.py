"""Sample only the local datamart-relay Compose lab. Python 3.10+, no SDK.

Run once per fresh output directory. Write a run ID to phase, wait for four
start rows, run the workload, clear phase, then wait for four end rows.
SIGTERM ends any open interval. Idle time never enters the counters.

CPU is percent of one core over the previous interval. Docker memory usage
includes cache. Working set subtracts inactive file pages. Block I/O bytes
are cumulative cgroup counters, not Kafka log sizes or physical disk writes.
In limits.csv zero denotes an unset Docker control, -1 means unlimited.
"""

import csv
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import http.client
import json
from pathlib import Path
import re
import signal
import socket
import sys
import time
from urllib.parse import urlencode

PROJECT = "datamart-relay"
SERVICES = ("k1", "k2", "k3", "queue")
LABEL = "com.docker.compose."
FIELDS = ("utc", "run_id", "service", "sample", "cpu_percent", "cpu_ns",
          "system_cpu_ns", "online_cpus", "memory_bytes", "working_set_bytes",
          "block_read_bytes", "block_write_bytes")


class Docker(http.client.HTTPConnection):
    """No CLI, Docker contexts, TCP fallback, redirects or remote engines."""

    def __init__(self, path):
        super().__init__("localhost")
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(5)
        self.sock.connect(self.path)

    def get(self, path):
        self.request("GET", path)
        response = self.getresponse()
        if response.status != 200:
            raise RuntimeError("Docker request failed")
        return json.load(response)


def containers(client):
    query = urlencode({"filters": json.dumps({"label": [LABEL+"project="+PROJECT]})})
    found = {}
    for row in client.get("/containers/json?" + query):
        labels = row["Labels"]
        name = labels.get(LABEL+"service")
        if labels.get(LABEL+"project") != PROJECT or name not in SERVICES:
            continue
        if name in found or row["State"] != "running":
            raise RuntimeError("ambiguous or inactive service")
        found[name] = "/containers/" + row["Id"]
    if set(found) != set(SERVICES):
        raise RuntimeError("incomplete lab")
    return found


def limits(name, config, vm, initial):
    # Exclude device paths. Preserve all per-device rates, including IOPS.
    row = dict(service=name, vm_cpus=vm["NCPU"], vm_memory_bytes=vm["MemTotal"],
               cpu_nanos=config["NanoCpus"], cpu_period_us=config["CpuPeriod"],
               cpu_quota_us=config["CpuQuota"], cpu_shares=config["CpuShares"],
               cpuset=config["CpusetCpus"], memory_limit_bytes=config["Memory"],
               memory_reservation_bytes=config["MemoryReservation"],
               memory_swap_limit_bytes=config["MemorySwap"],
               effective_memory_limit_bytes=initial["memory_stats"]["limit"],
               blkio_weight=config["BlkioWeight"])
    size = (config.get("StorageOpt") or {}).get("size", "0")
    if not re.fullmatch(r"[0-9.]+[KMGTPE]?I?B?", size, re.I):
        raise ValueError("unexpected storage quota")
    row["writable_layer_size_limit"] = size
    for field in ("ReadBps", "WriteBps", "ReadIOps", "WriteIOps"):
        devices = config.get("BlkioDevice"+field) or []
        rates = sorted(int(d["Rate"]) for d in devices)
        row["blkio_"+field.lower()] = "|".join(map(str, rates)) or "0"
    return row


def sample(name, run_id, kind, stats, prior):
    cpu = stats["cpu_stats"]
    total = cpu["cpu_usage"]["total_usage"]
    system = cpu["system_cpu_usage"]
    cores = cpu["online_cpus"]
    percent = ""
    if prior is not None:
        used = total - prior["cpu_stats"]["cpu_usage"]["total_usage"]
        elapsed = system - prior["cpu_stats"]["system_cpu_usage"]
        if elapsed > 0 and used >= 0:
            percent = round(100 * cores * used / elapsed, 4)
    mem = stats["memory_stats"]
    pages = mem["stats"]
    inactive = pages.get("total_inactive_file", pages.get("inactive_file"))
    working = mem["usage"] - inactive if inactive is not None else ""
    counters = stats["blkio_stats"]["io_service_bytes_recursive"]

    def io_bytes(op):
        if counters is None:
            return ""  # Distinguish missing accounting from measured zero.
        return sum(d["value"] for d in counters if d["op"].lower() == op)

    return (stats["read"], run_id, name, kind, percent, total, system, cores,
            mem["usage"], working, io_bytes("read"), io_bytes("write"))


def phase(directory):
    path = directory / "phase"
    value = path.read_text().strip() if path.exists() else ""
    if value and not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}", value):
        raise ValueError("invalid phase")
    return value


def main(directory):
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    directory.mkdir(parents=True, exist_ok=True)
    ready = directory / "resources.ready"
    ready.unlink(missing_ok=True)
    sockets = [Path("/var/run/docker.sock"), Path.home()/".docker/run/docker.sock"]
    path = str(next(p for p in sockets if p.is_socket()))
    with closing(Docker(path)) as client:
        vm = client.get("/info")
        targets = containers(client)
        configs = {s: client.get(targets[s]+"/json")["HostConfig"] for s in SERVICES}

    def stats(name):
        with closing(Docker(path)) as client:
            return client.get(targets[name]+"/stats?stream=false&one-shot=true")

    with ThreadPoolExecutor(max_workers=len(SERVICES)) as pool, \
            (directory/"resources.csv").open("x", newline="") as out:
        def snapshot():
            return dict(zip(SERVICES, pool.map(stats, SERVICES)))

        initial = snapshot()
        rows = [limits(s, configs[s], vm, initial[s]) for s in SERVICES]
        with (directory/"limits.csv").open("x", newline="") as limits_file:
            writer = csv.DictWriter(limits_file, fieldnames=rows[0].keys(), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        records = csv.writer(out, lineterminator="\n")
        records.writerow(FIELDS)
        out.flush()
        previous = {}

        def capture(run_id, kind):
            current = snapshot()
            for name in SERVICES:
                records.writerow(sample(name, run_id, kind, current[name], previous.get(name)))
            out.flush()
            previous.clear()
            if kind != "end":
                previous.update(current)

        active = ""
        ready.write_text("ready\n")
        while not stopping:
            run_id = phase(directory)
            if run_id != active:
                if active:
                    capture(active, "end")
                active = run_id
                if active:
                    deadline = time.monotonic() + 1
                    capture(active, "start")
            elif active and time.monotonic() >= deadline:
                deadline = time.monotonic() + 1
                capture(active, "tick")
            time.sleep(0.025)
        if active:
            capture(active, "end")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: python3 scripts/bench_resources.py OUTPUT_DIR")
    try:
        main(Path(sys.argv[1]))
    except Exception as exc:
        # Do not leak Docker API responses, private paths or container IDs.
        raise SystemExit(f"Resource collection failed ({type(exc).__name__}). "
                         "Check local lab services and output directory.") from None
