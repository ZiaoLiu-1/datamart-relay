# Datamart Relay release record

## Local bridge measurements · 2026-12-17 UTC

I ran [three complete local matrices](README.md#local-bridge-benchmark) with measurement commit `0ba9b82`. The Go observation bridge kept its existing acknowledgment path. Docker ran three KRaft brokers and RabbitMQ on one Mac. A separate reader checked 10.8 million Kafka records in 54 trials, with zero mismatches, missing or duplicate records. The 27 controls kept the AMQP path. All 81 trials drained 200,000 messages each. No synthetic data went to a live service.

The full 20% repeatability criterion remains **unmet**. The [first comparison](evidence/bench/repeat/comparison.csv) missed one control. The [second comparison](evidence/bench/recheck/comparison.csv) missed two Kafka settings and one control. Both kept the deployed observation settings within the target. Offline analysis at `a23d8ea` reproduced the saved figures. Both vet runs and all 78 regular tests with the race detector and local brokers passed without skips, including the old timestamp regression and the killed requeue child. The benchmark adapters passed a separate race-enabled smoke test.

No deployment, cloud resource, application or résumé change was made for this local run. The benchmark awaits personal reproduction before application use.

## Split intake · 2026-12-17 UTC

The [monitor](https://ziaoliu.io/pages/datamart-relay/) reports backend build `282c312cd2cb`. Its four containers share one existing Basic cluster, with five topics and 16 partitions. A single AMQPS connection carries separate alert and observation consumers. A manual Kafka requeue command handles quarantined input. [Operations](docs/live.md) describes the bounded replay and counter semantics.

The local test suite covers a saturated observation queue, delayed acknowledgements and a killed requeue process. Live tests use real traffic only. The [recovery measurements](evidence/recovery.json) distinguish broker ready depth from source publication times and counters. Public repository and page updates can follow a backend commit without restarting the four services.

## First live service · 2026-12-16 Toronto

The [public project](https://ziaoliu.io/pages/datamart-relay/) runs a continuous single-host Go relay using an existing Confluent Cloud Basic cluster. [Eleven acceptance checks](docs/acceptance.md), [operations](docs/live.md), [decisions](DECISIONS.md) and [the new tests](evidence/live/tests.md) document the release. Its private local Git history starts at the recording. No application, résumé or public repository was changed.

The original four-service build `97bf92e8492a` started before the 02:58:19–03:28:29 UTC observation on December 17. Across 182 samples the four processes were healthy, the clock was synchronized and the bridge had one established AMQPS connection. The independent read-committed count, Kafka receipts and API journal agreed on all 14,892 notification positions between the two frozen offset vectors. The 120-second outage drill and 60-second SSE disconnect occurred before that window. The first outage exposed a timestamp timeout defect. Its fix and the limits of the repeat are in [the decision record](DECISIONS.md).

The active alert view starts at first intake. Sampling cannot establish all-source completeness. This is an independent learning project with AI-assisted implementation. Reproduce and explain the work before attributing personal contributions to an application. The Mac is the authorized engineering checkout for this project, with the ARM64 server as the deployment target. Cloud fees accrue according to usage and the actual billing agreement. Recheck the billing page after settlement.

## Original static release · historical record

2026-12-16 Toronto (2026-12-17 UTC). The first release used one local development checkout. Only the static site and seven sanitized JSON receipts were published to [the project page](https://ziaoliu.io/pages/datamart-relay/). No portfolio-home, cloud, security or shared reverse-proxy configuration changes were required.

### Verified in the original recording

- The [run](site/run.json) and [20 separate trials](site/repeats.json) executed against three local Kafka 4.4.0 KRaft nodes. All 20 additional trials matched the expected B and G. Their individual reports live under [evidence/repeats](evidence/repeats/). The timing median is 51.9915 ms. The headline run took 53.655 ms.
- The [AMQP experiment](site/boundary.json) closed one RabbitMQ channel between the Kafka and AMQP acknowledgements. The new delivery occupied another Kafka offset. The [share group test](site/share.json) separately verified native dead-letter handling and redelivery.
- Killing the current partition leader in the isolated Compose lab produced a 13.779398 second acknowledgement gap including command overhead. All 4,096 ordered payloads matched after recovery. See the [receipt](site/failover.json). This run preceded a narrow follow-up to check for a local Docker socket and request cleanup on interruption. The follow-up compiled and passed vet. The destructive test was not repeated for those guards.
- A [39,697-byte public CAP document](site/cap.json) and [138-byte surface observation notice](site/source.json) each passed independent offset and checksum verification. Public capture was stopped. The original payloads were kept in the private local Kafka data volumes with finite retention. They are absent from the published site and portable source archive.
- [17 top-level Go tests](evidence/checks.txt) passed under the race detector with the Kafka integration enabled. Local module verification, vet, gofmt, JavaScript syntax checks and a Linux ARM64 cross-build passed. The CI definition is provided for future use. No hosted CI run or hosted Kafka deployment is claimed.
- The static publisher preview and deployment succeeded. All 16 files matched the [SHA-256 manifest](evidence/site.sha256) over HTTPS. Wide and narrow Chrome checks exercised stopping, resuming, stepping through five waiting messages, the final B and G state, the faulty comparison and the record ledger. The final page was checked at 1,960 and 391 CSS pixels. A small viewport emulates layout and does not validate a physical phone.
- The local HTTP recording API was exercised on loopback. Its automated tests check all reconnect positions, malformed and stale cursors, an altered state, and a completed stream. The site itself requires no running API. The three brokers, test queue and local server were stopped after verification.

### Where to resume the original recording

See the [runbook](README.md), [source contract](docs/source.md), [share lab](docs/share.md) and [interview route](docs/interview.md). The project does not try to run continuous national alert coverage. The share-group experiment is separate from the bounded CAP downloader. The public site cannot trigger broker operations. No Confluent resources were created or altered, and there is no public code repository or job submission in this release. Verify personal contribution before using this project in application materials.
