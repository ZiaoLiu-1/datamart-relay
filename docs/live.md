# Datamart Relay operating notes

The public entry point is [Datamart Relay](https://ziaoliu.io/pages/datamart-relay/). The static files share a path with a read-only API. The repository carries no credentials, source warning bodies or SSH addresses. Keep credentials on the host. The [decision record](../DECISIONS.md) explains the first failed recovery drill and its fix.

## Endpoints

All paths below are relative to the project page.

| GET | Response |
|---|---|
| [api/status](https://ziaoliu.io/pages/datamart-relay/api/status) | Process heartbeats, counters, recent metadata, 60-second rates, software versions, offsets, group lag, queue declaration and host clock state |
| [api/latency](https://ziaoliu.io/pages/datamart-relay/api/latency) | Signed milliseconds by product and stage, p50, p95 and p99 with sample sizes for the last hour and 24 hours |
| [api/alerts/active](https://ziaoliu.io/pages/datamart-relay/api/alerts/active) | Sorted active metadata only. It is possible for a newly started relay to have an empty set |
| [api/daily](https://ziaoliu.io/pages/datamart-relay/api/daily) | Latest 90 UTC day summaries, including the current partial day. Daily files remain on disk |
| `api/stream` | 64 simultaneous clients, heartbeat comments every 15 seconds. Last-Event-ID identifies a record in the merged journal. A reset event signals an unknown or expired position |
| `api/replay?from=...` | Two concurrent readers, 24-hour lookup horizon, at most 200 records and 20 records/s per reader, 20-second deadline. The end event reports count and limit |

The API has no write, download, retry or admin endpoint. nginx preserves the SSE cursor header and disables buffering. A browser that opts in with X-Relay-View receives a JSON offline envelope if the upstream API is unavailable. Other callers see 503. Poll status to reconnect. When Kafka is unreachable, check `kafka_ok`, the offset timestamp, the individual heartbeats and lag before interpreting the displayed counts.

```sh
base=https://ziaoliu.io/pages/datamart-relay/api
curl -fsS "$base/status" | jq 'del(.recent)'
curl -NfsS --max-time 20 "$base/stream"
python3 scripts/resume.py
python3 scripts/replay-check.py
```

The curl example stops at its time limit. The resume check uses two public curl readers, disconnects one for a real minute and compares IDs with the uninterrupted reader. The replay script checks offset order within each partition and reports the independently running downloader counter. A concurrent incoming alert can legitimately move that counter. Check the request timestamps before repeating the test.

## Kafka scope

Only the already configured Basic cluster named `datamart-relay` is in scope. The client uses SASL/PLAIN over TLS with the default idempotent producer and acknowledgements from all in-sync replicas. The original [topic settings](../evidence/live/topic-settings.json), [scoped ACLs](../evidence/live/acls.json) and [redacted key listing](../evidence/live/key-scope.json) document the first deployment. The second deployment adds only the quarantine topic and seven literal permissions.

| Topic | Partitions | Key | Retention |
|---|---:|---|---|
| dd.notify.alerts | 3 | CAP issuing office | 30 days |
| dd.notify.obs | 6 | SWOB station | 7 days |
| dd.notify.quarantine | 1 | Failure category | 30 days |
| alerts.cap | 3 | CAP identifier | 90 days |
| alerts.active | 3 | CAP identifier and internal suppression keys | Compacted |

A single service account has exact READ, WRITE and DESCRIBE access on the five topics. READ and DESCRIBE apply to `relay-fetcher-v1`, `relay-materializer-v1` and `relay-requeue-v1`. WRITE and DESCRIBE apply to `relay-materializer-txn-v1` and `relay-requeue-txn-v1`. There are no wildcard or cluster-scope ACLs. All four processes share this key. A split by service would require more keys than the chosen one-key design. The web process directly assigns partitions, leaving consumer group positions untouched. The separate local share-group lab is disabled here.

## Queues and manual recovery

One connection carries separate alert and observation channels. Their prefetch and maximum unconfirmed writes are 16 and 128 respectively. Each has its own Kafka client. During migration the bridge temporarily consumes the old queue on the same connection. It removes each old binding after a confirmed write from the corresponding new queue, drains the old queue and conditionally deletes it. A passive check cannot recreate that queue.

Inspect `bridge.queues` for the two accepted idle expiries, counts, last successful writes and ready depths at declaration. The broker may apply a stricter internal policy. `bridge.deployment` reports counters since the first start of the deployed commit, including restarts. A duplicate flag requires a previous confirmed identity in the process window. Two concurrently pending copies can both be unflagged.

The command below uses the existing deployment secret. It never opens an AMQP connection. The first invocation reads only. The second publishes recoverable notices and appends failures back to quarantine, advancing the group in the same Kafka transaction. Run it manually after a parser change. Avoid parallel invocations with the same transactional ID.

```sh
docker compose run --rm --no-deps bridge requeue --dry-run
docker compose run --rm --no-deps bridge requeue
```

A run stops at the stable end observed at startup. A successful conversion keeps the publication time and adds `requeued_from`. Another failure increments `attempts`. Requeued traffic is excluded from latency samples, including mixed materializer commits. Downstream consumers read committed data. Kafka retention and consumer group offset expiry still bound recovery.

## Deployment boundary

Use a clean, tested revision to build a static Linux ARM64 executable. The private host directory contains the binary, [compose.yaml](../deploy/compose.yaml), a mode-0600 `.env` and the owner-only `data/` directory. The environment file has KAFKA_BOOTSTRAP, KAFKA_KEY, KAFKA_SECRET, KAFKA_CLUSTER and KAFKA_REGION. No copy is needed in the source checkout. Never redirect a raw key listing into evidence. Preserve the existing ownership and Docker user IDs.

```sh
go mod verify
go vet ./...
go test -race ./...
mkdir -p .local
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath \
  -ldflags "-s -w -X main.commit=$(git rev-parse --short=12 HEAD)" \
  -o .local/relay-linux ./cmd/relay
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -o .local/count ./cmd/count
```

For a planned rollout, copy the executable to a temporary filename in the deployment directory, chmod it 0755, then atomically rename it to `relay`. Replace the Compose definition with the checked file. Bind mounts retain the old inode until a container is recreated. Use only the commands below in that directory during an authorized rollout. The public host already has the required [location block](../deploy/nginx.conf). Keep it ahead of the generic pages alias. Test nginx before reloading. Publish only `site/` using the existing static publisher. The site root, other projects, cluster and account are outside this rollout.

```sh
docker compose config -q
docker compose up -d --force-recreate bridge fetcher materializer api
docker compose ps --format '{{.Service}} {{.Health}}'
timedatectl show -p NTPSynchronized
curl -fsS http://127.0.0.1:18797/api/status | jq 'del(.recent)'
```

To roll back, atomically restore the previous known-good binary and matching Compose definition and recreate only these four services. Preserve `data/`, the original secret file, topics, group offsets and both durable queues. After migration use a split-queue build for rollback. Use the private publisher backup for the static site. No other stack should be restarted.

## Rechecking a release

- Run [observe.py](../scripts/observe.py) in the deployment directory with the target stack healthy and a fresh evidence output directory. It waits for real traffic and samples 182 times at ten-second intervals. It counts established AMQPS sockets inside the bridge network namespace. A momentary failure between samples cannot be excluded.
- `./count observations/status-end.json` on the host reads only committed records below that snapshot's offset vector. It uses the existing service secret locally, emits metadata totals and has a 250,000-record safety cap. It counts retained data, including tombstones and guards, separately from transaction markers. Use `-from` and `-until` for other publication windows.
- [bridge_window.py](../scripts/bridge_window.py) is a deliberate interruption. It stops only the bridge, waits two minutes after shutdown, starts it again and checks notifications observed within 50 seconds. Use exclusively for an authorized drill. Do not run it during the continuous window. Restarting a container destroys its in-process duplicate window.
- The active-set comparison uses the SHA-256 of the sorted API JSON including its trailing newline, plus the materializer's independent restoration hash over its canonical map. The encodings differ. Check for arriving updates or natural expiry before treating a difference as failure.
- [Browser checks](../scripts/check-page.cjs) and [interaction checks](../scripts/interact.cjs) use Playwright Core with a fresh Chrome profile. Set NODE_PATH to a private Playwright Core installation when needed. Pass `--offline` to replace API responses in the test tab only. This tests the unavailable state without stopping the service.
- `RELAY_HOST=<configured-alias> bash scripts/scan.sh` scans Git history, working files, local diagnostic logs and running Docker logs. Use Gitleaks 8 with redaction. Exact credential matching happens only on the server.
- Watch downloaded versus verified files, failed notices, retries, redelivery, lag, counter freshness, time synchronization and available disk. Recent private event and ACK files rotate hourly and are removed after roughly 27 hours. Daily summaries persist outside container filesystems. Only the materializer's state is rebuilt from Kafka at restart.
- Check the organization's usage page and [Confluent pricing](https://www.confluent.io/pricing/) for actual charges. Capacity, network and retained storage are separate billing dimensions. A missing billing row is inconclusive. Stop this project's services during an authorized shutdown. Stored data and standing cloud resources can continue to incur charges.

Data Source: Environment and Climate Change Canada. [Licence](https://eccc-msc.github.io/open-data/licence/readme_en/) · [Usage policy](https://eccc-msc.github.io/open-data/usage-policy/readme_en/) · [AMQP guidance](https://eccc-msc.github.io/open-data/msc-datamart/amqp_en/). Use [weather.gc.ca](https://weather.gc.ca/) for official warnings.

