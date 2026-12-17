# Datamart Relay

[Watch the recorded experiment](https://ziaoliu.io/pages/datamart-relay/) · [Inspect the main run](site/run.json) · [Repeat the analysis](scripts/repeat.py)

A weather app reads every update, acknowledges every message, and still shows two alerts that were cancelled. Can a fixed reader recover the right answer without calling the upstream service again?

The demo takes about 25 seconds. Pause at **F** to see five records waiting while the reader still shows B and U. Advance one step. The consumer removes U and remembers a cancellation that arrived before its target. When G arrives, compare the last two rows in the reader table. The original rule leaves two stale alerts, E and U. A new consumer group replays the same Kafka partition and ends with B and G.

## What actually ran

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

## Architecture and limits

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

## Reproduce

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

**Optional public intake** is described in [source notes](docs/source.md). No experiment injects faults into the public service. To stop the local containers while keeping their data, run `docker compose --profile boundary stop`.

## Inspect the recorded run offline

```sh
python3 -m http.server 8010 --bind 127.0.0.1 --directory site
```

Open [the local replay](http://127.0.0.1:8010/). The site reads its own JSON files. A direct file URL can block those requests. For the separate API, start `go run ./cmd/serve` from a second terminal. It rechecks the input hashes and active IDs before serving a finite recording on loopback.

```sh
curl -sS 'http://127.0.0.1:8787/v1/alerts/active?offset=2'
curl -NsS http://127.0.0.1:8787/v1/alerts/stream
```

The active endpoint returns the recorded state after the requested offset or after the last delivery by default. Each SSE event includes an ID tied to the run digest, single partition and offset. Send that value in `Last-Event-ID` to receive the remaining suffix. A mismatched recording returns 410, a completed cursor 204. The API has no live weather feed or public admin route.

## Attribution

Data Source: Environment and Climate Change Canada. [Data licence](https://eccc-msc.github.io/open-data/licence/readme_en/). This independent experiment offers no official alerts and has no government or vendor endorsement. All published experiment receipts omit the upstream file contents and private identifiers.

The storm illustration is AI-generated artwork. Fraunces and DM Sans are served locally under their bundled open font licences. The implementation and tests were developed with AI assistance. This project is independent of any prior employment.
