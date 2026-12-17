# One log, two readers

A download worker needs to retry one failed task. An auditor needs the full history, including failed tasks. This experiment gives both readers the same one-partition Kafka log.

## Recorded result

The local run at `2026-12-17T01:53:16.718443Z` used Apache Kafka 4.4.0, three brokers on one host, replication factor three and one share worker. Each input was a synthetic job label. No weather data or HTTP requests were involved.

| Job | Input offset | Broker delivery count | Worker action |
| --- | ---: | ---: | --- |
| fetch-ok | 0 | 1 | ACCEPT |
| fetch-retry | 1 | 1 | RELEASE |
| fetch-retry | 1 | 2 | ACCEPT |
| fetch-invalid | 2 | 1 | REJECT |

The worker explicitly acknowledged every delivery and checked the broker's partition response before polling again. The second attempt reused offset 1. The first record in the native dead-letter queue had the original `fetch-invalid` key and value. The producer wrote only to the input topic. A separate reader fetched the three original input records at offsets 0, 1 and 2, including the rejected task. This order describes one run. The check permits a different interleaving of the retry and the third job.

## Reproduce

Run from the project root with the local Docker Compose Kafka brokers ready.

```sh
mkdir -p .local
go run ./cmd/sharelab -out .local/share.json
```

The [program](../cmd/sharelab/main.go) uses random, run-specific topic and group names. It sets the share group's start position to earliest, limits acquisition to one record per poll, creates its own `dlq.` topic with `errors.deadletterqueue.group.enable=true`, and enables copying the original payload for this share group. It requests cleanup of those resources on exit. Broker-wide settings are unchanged. See [Kafka share-group operations](https://kafka.apache.org/44/operations/basic-kafka-operations/) and [the Kafka 4.4 upgrade notes](https://kafka.apache.org/44/getting-started/upgrade/).

The lab already had `share.version=2`. If native dead-letter support is unavailable, run `go run ./cmd/sharelab -dlq=false` to limit the checks to acknowledgments, redelivery and ordinary log reads. That mode omits `broker_dlq_task`.

## Interpretation

This checks a single explicit release and a single explicit rejection. It checks the first dead-letter record and makes no claim about uniqueness under crashes. A real downloader still needs idempotent side effects, a shared rate limit, backoff and a plan for expired acquisition locks. The experiment does not measure throughput, retention after compaction, delivery under worker failure or an advantage over another consumer design.
