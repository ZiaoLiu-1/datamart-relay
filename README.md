# Datamart Relay

A learning project on Confluent Cloud and Apache Kafka — by Ziao Liu

I wanted to replay a weather notification after I had already acknowledged it. I built a Go relay that stores Canadian weather file notices in Kafka. The live monitor lets me follow a notice from the source to my browser, replay a recent window and check how the relay recovers after a disconnect.

**[Open the live monitor](https://ziaoliu.io/pages/datamart-relay/)** · [Read the current status](https://ziaoliu.io/pages/datamart-relay/api/status) · [Watch the recorded lab](https://ziaoliu.io/pages/datamart-relay/#lab) · [Local benchmark](#local-bridge-benchmark)

## Architecture

```mermaid
flowchart LR
    S["MSC Datamart"] -->|One AMQPS connection| B["Go bridge"]
    B -->|Alert queue| A["dd.notify.alerts"]
    B -->|Observation queue| O["dd.notify.obs"]
    B -->|Invalid notice up to 64 KiB| Q["dd.notify.quarantine"]
    Q -->|Manual run| R["relay requeue"]
    R --> A
    R --> O
    R -->|Still invalid| Q
    A --> F["CAP fetcher"]
    F -->|Verified CAP bytes| C["alerts.cap"]
    C --> M["Materializer"]
    M --> T["alerts.active"]
    A --> P["Read-only API"]
    O --> P
    T --> P
    P -->|SSE and JSON| W["Browser"]
```

## Run locally

Use Go 1.26, Docker Compose v2, Python 3 and a C compiler for Go's race detector. The local lab starts three Kafka brokers and one RabbitMQ broker on loopback. It needs no cloud account or weather feed. Leave the production bridge off on your machine.

```sh
git clone https://github.com/ZiaoLiu-1/datamart-relay.git
cd datamart-relay
docker compose --profile boundary up -d --wait
go vet ./...
RELAY_TEST_BROKERS=127.0.0.1:19092 RELAY_TEST_AMQP=amqp://127.0.0.1:15673/ \
  go test -race -count=1 -p 1 -v ./...
docker compose --profile boundary stop
python3 -m http.server 8010 --bind 127.0.0.1 --directory site
```

Open the [recorded lab](http://127.0.0.1:8010/#lab). The local static server has no live API. The lab works from checked-in data while the live panel shows its unavailable state. The tests create isolated topics and queues. One test deliberately kills its own child process between the Kafka write and transaction commit.

## Known limits

- **Before Kafka.** ECCC documents a [10,000-message limit per queue](https://eccc-msc.github.io/open-data/msc-datamart/amqp_en/). With 27,898 observations in the preceding hour (7.75/s), that is about 21.5 minutes for observations. The 25-minute stop on 17 December 2026 produced a broker ready count of **12,344**, above the published limit. Kafka contained 12,359 observations published during the stop, versus a rate estimate of 11,624. Ready depth and publication time measure different things. The source offers no independent total, so this run cannot establish a hard cutoff or how many notices were lost. The separate alert queue can last up to its accepted 24-hour idle expiry, subject to depth and broker policy. One distinct alert was recovered. [See the measured windows](evidence/recovery.json).
- **After Kafka.** Replay requires retained input. A crash after a Kafka acknowledgement and before the corresponding AMQP acknowledgement can cause a repeat. A notification body larger than 64 KiB is dropped and counted. Other invalid notices enter quarantine for manual recovery.
- **Ordering.** Replay freezes committed ends and compares the next publication time on every unfinished partition. A partition's offset order takes priority when its own timestamps go backwards. The API stops after 200 notices or 20 seconds, limits output to 20 per second and downloads no source files.
- **Coverage.** The active view starts with the notices this relay received. It cannot discover a missing upstream alert. Clock skew affects source-to-bridge latency. The single-host measurements describe these runs only.

## AI assistance

I used AI to help design, implement, test and document the relay. The storm illustration was generated with AI. The live counters come from the running services. Synthetic inputs stay in the local lab.

## Independence

This personal learning project is unaffiliated with ECCC, Confluent and IBM. It is not an official warning service. For authoritative alerts, use [weather.gc.ca](https://weather.gc.ca/).

## Data and licences

Data Source: Environment and Climate Change Canada. The [MSC end-use licence](https://eccc-msc.github.io/open-data/licence/readme_en/) applies to the data. The relay retrieves only referenced CAP files and links to the originals. The [MIT licence](LICENSE) covers the code. Fraunces and DM Sans retain their bundled font licences.

## Trace a notice

[Operations](docs/live.md) · [Design decisions](DECISIONS.md) · [Original measurements](docs/acceptance.md) · [CI](https://github.com/ZiaoLiu-1/datamart-relay/actions/workflows/checks.yml)

1. [Forward and acknowledge](internal/intake/forward.go) matches each Kafka result to its own AMQP delivery.
2. [Recover a notice](internal/intake/requeue.go) commits output and input offsets in one Kafka transaction. A failed retry waits at the tail for the next manual run.
3. [Commit a batch](internal/material/transaction.go) writes active changes and advances CAP input offsets together. HTTP and AMQP operations remain outside the transaction.
4. [Resume the stream](internal/monitor/stream.go) returns to a specific position in the API journal. [Historical replay](internal/monitor/replay_merge.go) instead reads the Kafka log using a bounded heap merge.

## Local bridge benchmark

How quickly can the bridge drain a full RabbitMQ queue while it waits for Kafka to confirm each write? I measured the observation path on one laptop. These results describe the local lab only. They do not estimate cloud or production capacity.

Use Go 1.26, Python 3.10+ and local Docker Compose v2. Run this from the repository root on the same machine with an unused output directory.

```sh
scripts/bench.sh .local/bench-check --compare evidence/bench/report
```

To set a baseline on another machine, run `scripts/bench.sh .local/baseline`, then compare against that directory. The script starts the Compose lab. When finished, run `docker compose --profile boundary stop` if you started the lab for this test.

### Results

I ran commit `0ba9b82dfaa48a088799fa0fdbd3486a2632156e` on a MacBook Air (Mac14,2) with an 8-core Apple M2, 8 GiB RAM and a 251 GB Apple AP0256Z SSD. Go 1.26.0 and franz-go v1.22.4 ran on the host with `GOMAXPROCS=4`. Three Kafka 4.4.0 KRaft brokers and RabbitMQ 4.4.2 shared 8 vCPUs and 3.84 GiB of memory in Docker Engine 24.0.7. No separate CPU, memory or block I/O quotas were set on the four containers.

Each setting ran three times with 200,000 messages per run. Values are medians of the three runs. Brackets show the minimum and maximum throughput.

| Mode | In flight | Linger (ms) | Messages/s [range] | MB/s | Kafka p50 / p95 / p99 (ms) | Bridge p50 / p95 / p99 (ms) | Drain (s) |
|:--|--:|--:|--:|--:|--:|--:|--:|
| kafka | 16 | 0 | 1,964 [1,772–2,145] | 0.285 | 4.464 / 16.578 / 36.722 | 4.549 / 16.734 / 37.029 | 101.911 |
| kafka | 16 | 10 | 1,090 [1,064–1,091] | 0.158 | 12.175 / 15.366 / 23.490 | 12.901 / 16.408 / 24.675 | 183.600 |
| kafka | 128 | 0 | 6,665 [6,659–7,242] | 0.966 | 9.425 / 35.399 / 59.983 | 9.705 / 35.813 / 60.462 | 30.078 |
| kafka | 128 | 10 | 7,668 [7,636–8,035] | 1.112 | 9.576 / 14.688 / 30.931 | 11.697 / 16.968 / 33.091 | 26.144 |
| kafka | 512 | 0 | 10,029 [9,437–10,350] | 1.454 | 16.494 / 59.924 / 100.507 | 17.903 / 63.305 / 101.752 | 20.032 |
| kafka | 512 | 10 | 15,039 [13,364–17,066] | 2.181 | 9.708 / 20.640 / 51.681 | 13.875 / 26.816 / 57.713 | 13.395 |
| noop | 16 | — | 10,476 [10,255–12,272] | 1.519 | — | 0.059 / 0.197 / 0.296 | 19.100 |
| noop | 128 | — | 16,350 [15,400–16,658] | 2.371 | — | 0.056 / 0.228 / 0.361 | 12.251 |
| noop | 512 | — | 19,244 [14,665–19,330] | 2.790 | — | 0.055 / 0.206 / 0.310 | 10.407 |

**Correctness passed. The full 20% repeatability check failed.** All 54 Kafka trials matched 200,000 bodies and keys each, with zero missing, duplicate or unexpected records. Each of the 27 controls acknowledged all 200,000 deliveries. The [first repeat](evidence/bench/repeat/comparison.csv) passed all six Kafka settings. Its 16-message control was 20.40% faster than baseline. On a [second complete repeat](evidence/bench/recheck/comparison.csv), Kafka 128/0 and 512/10 were 26.84% and 26.25% slower. The 512-message control was 26.27% slower. Both comparisons returned exit code 1. No trials were excluded.

The deployed observation settings of **128 in flight and 10 ms linger** produced median rates of **7,668**, **8,055** and **7,543 messages/s** in the three matrices. Across those nine individual trials the median rate was **7,728 messages/s**, the median of the nine bridge p99s was **29.6 ms**, and the median drain took **25.95 s**. These are separate medians. The control also slowed at the largest window, so the data cannot attribute the change to Kafka alone. No live configuration changed.

The three matrices used the same measurement commit. The [offline summary checks](scripts/bench_summary.py) at `a23d8ea` revalidated the saved CSVs and calculated container totals. To check a saved run without launching services, use `python3 scripts/bench_summary.py evidence/bench/repeat --compare evidence/bench/report`. It regenerates the derived tables and reports the recorded threshold failure.

[Baseline trials](evidence/bench/report/runs.csv) · [Minimum, median and maximum for each metric](evidence/bench/report/summary.csv) · [First repeat](evidence/bench/repeat/summary.md) · [Second repeat](evidence/bench/recheck/summary.md) · [Environment](evidence/bench/report/environment.json) · [Limits](evidence/bench/report/limits.csv)

### Measurement details

- **Input.** Each trial warms up the producer on a separate topic with 4,096 deliveries. With consumption stopped, the publisher then fills a durable queue with 200,000 persistent synthetic SWOB notifications. It checks publisher confirmations, the ready count and zero consumers. Each 145-byte body has a unique path. Each of 1,000 stations has 200 messages, shuffled with Go PCG seeds `20261217` and `7`. Each run records a SHA-256 hash of the ordered bodies.
- **Forwarding.** The [test adapters](internal/intake/bench_forward_test.go) call [the bridge loop](internal/intake/forward.go) with its parser, duplicate window, receipt file and individual AMQP acknowledgments. Each window sets AMQP prefetch, the in-flight limit and the producer buffer together. Each fresh Kafka topic has six partitions, replication factor three and minimum ISR two. All replicas must be in sync before the trial. The client uses `acks=all`, idempotence and its default Snappy compression with uncompressed fallback.
- **Rates.** Divide 199,999 intervals by seconds between the first and last successful Kafka callbacks. MB/s counts the original body bytes in decimal MB. The no-op control replaces the Kafka write with an immediate completion and times the first to last AMQP ACK return. Compare `amqp_msg_s` across both paths for identical timing boundaries. The control includes parsing, receipt writes and AMQP, so it cannot isolate RabbitMQ's capacity.
- **Latency.** Kafka timing spans `Produce` through callback entry. Bridge timing starts when the adapter receives a delivery from the AMQP client, includes its handoff to the loop and ends when `Ack(false)` returns locally. This excludes queue wait. Each trial uses nearest-rank percentiles.
- **Drain.** Timing starts just before the AMQP connection, includes channel and QoS setup and ends at the last ACK return. The producer is warm but the measurement topic is fresh. A separate `fenced_s` includes cancelling the consumer and checking zero ready messages on the same channel. Prefill, Docker startup and Kafka verification are outside both times.
- **Checks.** A [separate read-committed client](internal/intake/bench_verify_test.go) checks each body and station key up to six frozen partition ends, including extra records. The control has no Kafka output. The comparison checks input hashes, public hardware and software settings and container limits. VM-reported memory may vary by up to 1%. No device serial number is recorded.
- **Resources.** [Docker samples](evidence/bench/report/resources.csv) bracket each drain and repeat roughly every second. [Per-trial totals](evidence/bench/report/resources_by_run.csv) use start and end counter differences for CPU and block I/O. One core is 100%. Sampled memory includes cache, while working set excludes inactive file pages. The counters exclude the host Go process.

## Lab · recorded on a local cluster

[Watch the recorded experiment](https://ziaoliu.io/pages/datamart-relay/#lab) · [Inspect the main run](site/run.json) · [Repeat the analysis](scripts/repeat.py)

A weather app reads every update, acknowledges every message, and still shows two alerts that were cancelled. Can a fixed reader recover the right answer without calling the upstream service again?

The demo takes about 25 seconds. Pause at **F** to see five records waiting while the reader still shows B and U. Advance one step. The consumer removes U and remembers a cancellation that arrived before its target. When G arrives, compare the last two rows in the reader table. The original rule leaves two stale alerts, E and U. A new consumer group replays the same Kafka partition and ends with B and G.

## Recorded measurements

The lab used Go 1.26, franz-go 1.22.4 and three Apache Kafka 4.4.0 KRaft nodes in Docker on **one** Apple Silicon Mac. Each experiment had one input partition to make the order explicit. Replication factor was three, minimum in-sync replicas two, producer acknowledgements all. The browser animates recorded steps at a readable pace. The lab only listens on loopback. No cloud cluster is needed.

| Check | Observation | Evidence |
| --- | --- | --- |
| Consumer restart | Committed next offset 3, stopped the reader for 1,627.085 ms, then restored state and committed five waiting deliveries in 53.655 ms. All four readers finished at 9. | [Timeline, offsets and digests](site/run.json) |
| Repeatability | All 20 additional trials recovered the expected IDs. Median catch-up was 51.99 ms, with a range of 34.07–82.80 ms. | [Summary](site/repeats.json) and [individual runs](evidence/repeats/) |
| Reprocessing | The deliberately broken reader ignored cancellations and retained B, E, G and U. A fresh reader rebuilt B and G from offset zero. | [Fixed input and independent expected sets](internal/replay/fixture.go) |
| AMQP handoff | A local RabbitMQ classic queue had no messages left after nine acknowledgements. Closing the channel after a Kafka write but before its AMQP acknowledgement caused a repeat, so the second log held ten records. Both runs ended in B and G. | [Two trials](site/boundary.json) |
| Transactional checkpoint | After an explicit abort, the input position stayed at 5. An uncommitted reader saw checkpoint offsets 0, 2 and 4. A committed reader saw 0 and 4. Restoration and retry advanced the input to 9. | [Transaction test](internal/replay/transactions.go) |
| Leader failure | The partition leader process was killed after 2,048 confirmed writes. Another 2,048 completed with two replicas in sync. After rejoining, an independent reader matched all 4,096 payloads and offsets. | [Failure receipt](site/failover.json) |
| Share group | A released task returned at the same offset with delivery count 2. The broker copied a rejected task to a dead-letter queue. An ordinary reader still read the three original jobs. | [Receipt](site/share.json) and [method](docs/share.md) |
| Public CAP capture | A public AMQPS notification led to a 39,697-byte CAP document with two info blocks and three references. The bridge verified its size and upstream digest. A fresh reader verified the stored bytes and parsed them without fetching again. | [CAP receipt](site/cap.json) and [source notes](docs/source.md) |
| Observation notice | A real 138-byte observation notification from MSC Datamart was written to Kafka and read back byte for byte. | [SWOB receipt](site/source.json) |

The nine CAP deliveries are **synthetic**, with eight unique message identities. The CAP and observation checks use separate public AMQPS subscriptions. The share-group trial uses controlled job labels with no HTTP side effects. The failover test uses numbered values. These are separate experiments with different inputs.

## Lab architecture and limits

```text
Public MSC Datamart → AMQPS → Go bridge → Kafka → independent readback
                                  └─ one-shot CAP mode also stores the original XML

Controlled CAP XML → retained Kafka log ┬─ baseline group
                                       ├─ interrupted group → checkpoint → rejoin
                                       ├─ faulty group → fixed group replays independently
                                       └─ transaction group → compacted checkpoint topic

Verified run JSON → interactive static site
                  └─ optional local snapshot and SSE replay API
```

- A queue with a longer idle expiry can survive a short outage. The experiment focuses on recovering messages **after acknowledgement** and reprocessing them under new rules. [MSC queue guidance](https://eccc-msc.github.io/open-data/msc-datamart/amqp_en/) and [RabbitMQ expiry](https://www.rabbitmq.com/docs/ttl) explain why five minutes is a poor universal loss threshold.
- The handoff can repeat. New writes with the same logical identity can receive new Kafka offsets. The reducer keys on the [CAP](https://docs.oasis-open.org/emergency/cap/v1.2/CAP-v1.2.html) sender, identifier and sent time. It rejects a conflicting digest, tracks every referenced ID and checks expiry at the fixed cutoff. An update or cancellation can arrive first. [Implementation](internal/replay/state.go) · [tests](internal/replay/state_test.go)
- The interrupted reader serializes its finite state in memory and closes the Kafka client cleanly. A separate [transaction experiment](internal/replay/transactions.go) persists the checkpoint and input position atomically in Kafka. Neither AMQP acknowledgements nor HTTPS or SSE are in that transaction. [Kafka delivery semantics](https://kafka.apache.org/44/design/design/)
- The state model tracks message lifetimes within a bounded fixture. It does not compute geographic coverage or handle an unbounded history. Identity lookup is expected O(1), suppressing k targets takes O(k), and enumerating n retained identities and sorting a active IDs takes O(n + a log a). A production implementation would need a retention and state-pruning policy.
- Replay requires the input to have reached Kafka and still be retained. The local lab configures 24-hour log retention. The actual deletion time depends on segments and cleanup. Reports survive independently. There is no claim of recovery from an entire host outage or a quantified ECCC delivery guarantee.

## Reproduce the lab

Use Go 1.26 or a Go installation with automatic toolchain selection, Docker Compose v2 and Python 3.10+. Run these commands in this directory. All tests here use local, synthetic inputs unless the separate public capture command is explicitly invoked.

```sh
go mod verify
go vet ./...
go test -race ./...
docker compose --profile boundary up -d --wait
docker compose exec -T k1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server k1:9092 describe --status
```

Wait for the three voters and a leader. The broker endpoints are 127.0.0.1 ports 19092–19094. The optional RabbitMQ profile uses port 15673. Keep these lab services private.

```sh
mkdir -p .local
RELAY_TEST_BROKERS=127.0.0.1:19092 go test -race -count=1 ./internal/replay
go run ./cmd/replay -out .local/run.json
go run ./cmd/boundary > .local/boundary.json
go run ./cmd/sharelab -out .local/share.json
python3 scripts/repeat.py --summarize --output evidence/repeats | diff -u site/repeats.json -
python3 scripts/repeat.py --output .local/new-trials > .local/new-timings.json
```

The repeat command requires an unused output directory. Each run uses fresh topics and groups on the same warm cluster. The 300 ms setting is an additional gap between deliveries. Catch-up starts before restoring the checkpoint and ends after the fifth backlog commit. It excludes the offline interval. The results are small, controlled recovery measurements, unsuitable for forecasting production throughput or warning latency.

**Optional fault injection** stops one broker in this dedicated Compose project. Finish other experiments first. Run `go run ./cmd/failover -stop-local-leader > .local/failover.json` from this directory. The command restarts the broker and waits for all three replicas. If the command itself is interrupted, run `docker compose up -d`. The measured 13.779 s between acknowledgements includes Docker invocation and client retries.

**Historical one-shot intake** is described in [source notes](docs/source.md). Keep it off while the live bridge is connected. The lab commands do not target the public service. To stop the local containers while keeping their data, run `docker compose --profile boundary stop`.

## Inspect the recorded run offline

```sh
python3 -m http.server 8010 --bind 127.0.0.1 --directory site
```

Open [the local replay](http://127.0.0.1:8010/). The site reads its own JSON files. A direct file URL can block those requests. For the separate API, start `go run ./cmd/serve` from a second terminal. It rechecks the input hashes and active IDs before serving a finite recording on loopback.

```sh
curl -sS 'http://127.0.0.1:8787/v1/alerts/active?offset=2'
curl -NsS http://127.0.0.1:8787/v1/alerts/stream
```

The active endpoint returns the recorded state after the requested offset or after the last delivery by default. Each SSE event includes an ID tied to the run digest, single partition and offset. Send that value in `Last-Event-ID` to receive the remaining suffix. A mismatched recording returns 410, a completed cursor 204. This optional loopback API serves the recording. The public live API uses the separate relay binary.
