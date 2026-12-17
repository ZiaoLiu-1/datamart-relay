"""Run one complete local bridge matrix. Invoke via scripts/bench.sh."""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import plistlib
import subprocess
import sys
import tempfile
import time

COMPOSE = ["docker", "compose", "-p", "datamart-relay", "-f", "compose.yaml", "--profile", "boundary"]
CASES = [(16, 0), (128, 10), (512, 0), (128, None), (16, 10),
         (128, 0), (512, 10), (16, None), (512, None)]
FIELDS = ("run_id started_utc mode limit linger_ms round rows body_bytes input_sha256 "
          "ready_before ready_after ack_count elapsed_s msg_s amqp_msg_s MB_s "
          "kafka_p50_ms kafka_p95_ms kafka_p99_ms bridge_p50_ms bridge_p95_ms "
          "bridge_p99_ms drain_s fenced_s matched missing duplicates unexpected").split()


def output(*command):
    return subprocess.check_output(command, text=True).strip()


def describe():
    hw = dict(os=platform.system(), arch=platform.machine(), cpus=os.cpu_count())
    if hw["os"] == "Darwin":
        disk = plistlib.loads(subprocess.check_output(["diskutil", "info", "-plist", "disk0"]))
        hw.update(model=output("sysctl", "-n", "hw.model"),
                  cpu=output("sysctl", "-n", "machdep.cpu.brand_string"),
                  memory_bytes=int(output("sysctl", "-n", "hw.memsize")),
                  disk=disk["MediaName"], disk_bytes=disk["TotalSize"])
    elif hw["os"] == "Linux":
        model = Path("/sys/class/dmi/id/product_name")
        cpu = Path("/proc/cpuinfo").read_text().splitlines()
        hw.update(model=model.read_text().strip() if model.exists() else "unavailable",
                  cpu=next((s.split(":", 1)[1].strip() for s in cpu if s.startswith("model name")), hw["arch"]),
                  memory_bytes=os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"))
    hw["vm_cpus"], hw["vm_memory_bytes"] = map(int, output(
        "docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}").split())
    # Hash the public hardware description only. No host identifier or serial.
    hw["machine_id"] = hashlib.sha256(json.dumps(hw, sort_keys=True).encode()).hexdigest()[:12]
    return dict(**hw, commit=output("git", "rev-parse", "HEAD"),
                go=output("go", "env", "GOVERSION"),
                franz_go=output("go", "list", "-m", "-f", "{{.Version}}", "github.com/twmb/franz-go"),
                gomaxprocs=int(os.environ["GOMAXPROCS"]),
                images=sorted(set(output(*COMPOSE, "config", "--images").splitlines())),
                docker=output("docker", "version", "--format", "{{.Server.Version}}"),
                partitions=6, replication_factor=3, min_isr=2, acks="all",
                compression="franz-go defaults (Snappy, none)", warmup=4096,
                stations=1000, per_station=200, pcg_seed=[20261217, 7])


def matrix(binary, out):
    with (out/"runs.csv").open("x", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        for i in range(3):
            # Rotate the starting case to distribute cold and late-run effects.
            for j, (limit, linger) in enumerate(CASES[3*i:] + CASES[:3*i]):
                mode = "noop" if linger is None else "kafka"
                print(f"[{i*9+j+1:02}/27] {mode} {limit} / {linger} ms", flush=True)
                with tempfile.TemporaryDirectory() as receipts:
                    env = dict(os.environ, RELAY_DATA=receipts, BENCH_OUT=str(out),
                               BENCH_MODE=mode, BENCH_LIMIT=str(limit),
                               BENCH_LINGER=str(linger or 0), BENCH_ROUND=str(i+1))
                    test = subprocess.run([binary, "-test.run=^TestLocalBridgeMatrix$",
                                           "-test.timeout=12m", "-test.v"], env=env,
                                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
                found = [json.loads(s.removeprefix("BENCH_RESULT ")) for s in test.stdout.splitlines()
                         if s.startswith("BENCH_RESULT ")]
                if len(found) == 1:
                    row = found[0]
                    writer.writerow(row)
                    handle.flush()
                if test.returncode or len(found) != 1 or "status persistence error" in test.stdout:
                    raise SystemExit(test.stdout)
                print(f"  {row['msg_s']:.1f} msg/s  {row['drain_s']:.3f} s  "
                      f"ACK {row['ack_count']}  matched {row.get('matched', 'n/a')}", flush=True)


def run(out):
    out.mkdir(parents=True, exist_ok=False)
    subprocess.run(COMPOSE + ["up", "-d", "--wait", "--wait-timeout", "150"], check=True)
    with tempfile.TemporaryDirectory() as tmp:
        binary = Path(tmp)/"bridge.test"
        subprocess.run(["go", "test", "-c", "-tags", "relaybench", "-o", binary, "./internal/intake"], check=True)
        (out/"environment.json").write_text(json.dumps(describe(), indent=2) + "\n")
        (out/"phase").touch()
        sampler = subprocess.Popen([sys.executable, "scripts/bench_resources.py", out])
        try:
            until = time.monotonic() + 30
            while not (out/"resources.ready").exists():
                if sampler.poll() is not None or time.monotonic() >= until:
                    raise SystemExit("Resource sampler unavailable")
                time.sleep(.1)
            matrix(binary, out)
        finally:
            sampler.terminate()
            sampler.wait(timeout=20)
            for name in ("resources.ready", "phase"):
                (out/name).unlink(missing_ok=True)
        if sampler.returncode:
            raise SystemExit("Resource sampler failed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, nargs="?",
                        default=Path(".local")/datetime.now(timezone.utc).strftime("bench-%Y%m%dT%H%M%SZ"))
    parser.add_argument("--compare", type=Path)
    args = parser.parse_args()
    if os.environ.get("RELAY_TEST_BROKERS") != "127.0.0.1:19092" or not os.environ.get("DOCKER_HOST", "").startswith("unix://"):
        parser.error("Run scripts/bench.sh with local Docker")
    if args.out.exists():
        parser.error("Select an unused output directory")
    if args.compare and not (args.compare/"runs.csv").is_file():
        parser.error("Baseline is missing runs.csv")
    run(args.out)
    command = [sys.executable, "scripts/bench_summary.py", args.out]
    if args.compare:
        command.extend(["--compare", args.compare])
    summary = subprocess.run(command)
    print("Results in", args.out)
    sys.exit(summary.returncode)


if __name__ == "__main__":
    main()
