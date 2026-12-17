# One-shot source experiment · historical lab

The continuous service now owns the one public AMQPS connection. Do not launch these historical one-shot examples concurrently. Use the [live runbook](live.md) and inspect retained data first.

The [CAP receipt](../site/cap.json) records one real announcement received on December 17, 2026 at 01:57 UTC. The bridge downloaded the 39,697-byte file, checked its announced length and content digest, parsed two info blocks and three references, then stored the original bytes in Kafka. After closing AMQPS, a new Kafka reader verified the stored bytes using SHA-256 and parsed them again. A second command verified the receipt against the original local log. The two single-partition topics both assigned offset zero. This first receipt used implicit partition zero. Subsequent captures also include the partition numbers.

The [observation receipt](../site/source.json) came from one real MSC Datamart AMQPS delivery. The 138 bytes are a V02 notice advertising a surface observation file. The bridge wrote those bytes to Kafka, acknowledged the notice and read the same bytes back through a second Kafka client. It never fetched the observation file. The nine messages in the recovery experiment are separately controlled CAP fixtures. The site serves saved evidence and has no route to the source broker.

## Reproduce a capture

Start the three local Kafka nodes described in the project README. Run the following once from the repository root with outbound AMQPS access to the public data service. Use your own resulting receipt for verification.

```sh
mkdir -p .local
go run ./cmd/bridge -swob -wait 60s > .local/observation.json
go run ./cmd/bridge -verify .local/observation.json
```

The SWOB command opens an exclusive, auto-deleting queue for one observation notice. It sends a manual acknowledgement only after Kafka confirms the write. The queue disappears on disconnect, so this check establishes no upstream outage guarantee. A newly created cluster will not contain the published run. The local cluster has finite retention. Verification requires the original bytes at the recorded partition and offset. It checks the SHA-256 without contacting Datamart and fails on a missing or different record.

To wait for **one** public CAP file notification and fetch the advertised file, use the default capture mode.

```sh
go run ./cmd/bridge -wait 10m > .local/cap.json
go run ./cmd/bridge -verify .local/cap.json
```

Only run the second command after a successful capture. CAP traffic can be quiet. A timeout produces a nonzero exit and no receipt. Reuse the queue suffix printed to stderr with `-queue` to resume within the ten-minute idle window. Keep the suffix private to avoid collisions on this shared public broker. Never run the capture in an unbounded retry loop.

## Ordering and scope

1. The [official subscription example](https://raw.githubusercontent.com/MetPX/sarracenia/stable/sarracenia/examples/subscribe/ddc_cap-xml.conf) selects `v02.post.*.WXO-DD.alerts.cap.#` on `xpublic`. The named queue has a prefetch of one and expires after ten minutes of inactivity. The [AMQP service](https://eccc-msc.github.io/open-data/msc-datamart/amqp_en/) can lose notices before this bridge receives them.
2. The bridge parses the [V02 triple](https://raw.githubusercontent.com/MetPX/sarracenia/stable/sarracenia/postformat/v02.py) and writes the validated notice to `datamart.notice.v1`. One bounded HTTPS GET retrieves the CAP bytes. The allowlist accepts the dated CAP path on the main Datamart host, its dd1/dd2 mirrors or HPFX. It blocks redirects, validates the announced size and MD5 or SHA-512 when supplied, and limits the response to 512 KiB. The legacy MD5 field checks file consistency. TLS authenticates the server.
3. The XML reader checks the root namespace and extracts [CAP 1.2](https://docs.oasis-open.org/emergency/cap/v1.2/CAP-v1.2.html) identity, status, scope, references and info expiries. It handles Public Alert, Update and Cancel records with Actual, Test or Exercise status. It does not validate the entire schema or infer active areas. An absent expiry remains unset.
4. The bridge writes the original document to `datamart.cap.v1` under a SHA-256 key linked to the notice position. Both writes require all in-sync replicas. For new topics the local lab requests one partition, three replicas and at least two in-sync replicas. Observation mode instead uses `datamart.swob-notice.v1`.
5. Only after both writes succeed does the bridge acknowledge the CAP delivery. The writes and the AMQP acknowledgement are independent. A crash can leave a notice without a document, or cause a duplicate on redelivery. An invalid delivery remains unacknowledged and needs investigation. The bridge does not implement a dead-letter queue or exactly-once processing.
6. A new reader seeks the saved document offset, verifies the SHA-256 and parses the bytes again. The receipt omits upstream paths, queue names and warning text. The publication time is from the sender’s clock. The reception and acknowledgement timestamps are from the bridge. Their differences are not a calibrated latency benchmark.

Run `go test -race ./cmd/bridge ./internal/source` for offline validation including injected write, download, parsing and acknowledgement failures.

Data Source: Environment and Climate Change Canada. [End-use licence](https://eccc-msc.github.io/open-data/licence/readme_en/) · [Service usage policy](https://eccc-msc.github.io/open-data/usage-policy/readme_en/). This independent experiment has no government affiliation or endorsement. It provides no operational warnings.
