# A short technical walkthrough

This is a demonstration guide. Keep the scope of personal work separate from what the program proves. The run IDs, metrics and implementation choices refer to this repository.

## Start with the live path

Open [Live](https://ziaoliu.io/pages/datamart-relay/#live). Select the bridge and Kafka. Trace one observation by its position in the stream. Switch to **Replay from Kafka**, select **10 minutes ago**, then **Start replay**. The result is bounded. Each partition has its own order. No CAP file download is needed.

For a failure example, compare the first two-minute outage with the repeat in [the decisions](../DECISIONS.md). Explain why putting the source publication time in a record changed the client timeout behavior. Reproduce it with the local TestKafkaPublicationAge regression. Only describe changes you can personally explain or reproduce.

## A 45-second route through the recorded lab

1. Open [the replay](https://ziaoliu.io/pages/datamart-relay/#lab). Click **Watch the replay**. Explain that a weather app can have the wrong list even after reading every message.
2. Select **F**. Kafka has reached offset 7. The last record the reader applied was offset 2. It committed **3**, the next record to read. Its display still contains B and U.
3. Select the return arrow. The reader catches up through offset 7. C cancels U, D cancels E before E arrives, and receiving U again cannot reactivate it. F is expired at the evaluation time. The active list contains only B.
4. Advance to G. Compare B and G with the four IDs retained by the reader that ignored cancellations. A new group can apply a fix without asking the publisher to resend anything.
5. Open **Additional checks**. In the handoff trial, deliberately closing the AMQP channel between confirmations produced one extra Kafka record. Ask which counter should change and which one should stay the same.

## Engineering questions to rehearse

**Why keep Kafka when the AMQP queue can live longer?** A longer idle timeout helps a disconnected client. Acknowledged records were gone from our ordinary test queue. Independent readers could still use the retained log. A separate durable archive could also support reprocessing. Kafka additionally tracks independent group positions and permits transactional checkpoints.

**Why does a cancellation need durable state?** At delivery 5, the active list contains B. That list alone says nothing about the unseen E. Restoring only B would allow E to appear at delivery 6. The checkpoint also restores the suppression set and the seen identities. Try changing this in a private copy and run the checkpoint tests.

**What did the transaction prove?** One explicit abort left the committed position at 5. The checkpoint at output offset 2 was visible to a read-uncommitted reader and hidden from a read-committed reader. A new session rebuilt B and G. This test covers Kafka offsets and Kafka checkpoints. It makes no delivery guarantee to a browser.

**Why one input partition?** A deterministic trace makes the failure easy to check. CAP references cross message IDs, so dividing messages by their unique IDs would scatter one logical update chain. Scaling would require routing related messages together, tracking cross-partition dependencies, or reconciling independent updates. A resumable multi-partition public stream would need an explicit merge cursor.

**Which times are meaningful?** The measurement spans state restoration, group rejoin, processing and synchronous commits for five records. The spread among twenty runs matters more than a single precise number. No timing here measures when a resident receives a warning. The separate leader test measures a gap between two acknowledgements and includes process-control overhead.

## Before claiming individual ownership

- Trace one message from receipt to acknowledgement in [the bridge](../cmd/bridge/main.go) and explain the failure window in [the controlled experiment](../cmd/boundary/main.go).
- Predict what happens when E arrives before D, then verify your prediction in a new test. Keep the diff and test output.
- Reproduce one run with a different inter-delivery gap. Explain why the measured offline interval changes and why catch-up may vary even with identical inputs.
- Record what you personally changed and reviewed. The initial code, tests and visual design were AI-assisted. Keep this independent experiment separate from an employer's systems.
