Each setting ran three times with 200,000 messages per run. Values are medians of the three runs. Brackets show the minimum and maximum throughput.

| Mode | In flight | Linger (ms) | Messages/s [range] | MB/s | Kafka p50 / p95 / p99 (ms) | Bridge p50 / p95 / p99 (ms) | Drain (s) |
|:--|--:|--:|--:|--:|--:|--:|--:|
| kafka | 16 | 0 | 1,853 [1,728–1,959] | 0.269 | 4.647 / 17.772 / 42.345 | 4.737 / 17.915 / 42.475 | 107.942 |
| kafka | 16 | 10 | 1,029 [1,017–1,053] | 0.149 | 12.718 / 16.547 / 28.025 | 13.461 / 17.620 / 29.786 | 194.479 |
| kafka | 128 | 0 | 4,876 [4,495–6,352] | 0.707 | 11.926 / 49.253 / 96.309 | 12.241 / 49.814 / 97.159 | 41.253 |
| kafka | 128 | 10 | 7,543 [7,369–7,728] | 1.094 | 9.681 / 15.333 / 30.079 | 11.892 / 17.444 / 31.778 | 26.589 |
| kafka | 512 | 0 | 9,350 [6,760–9,400] | 1.356 | 16.951 / 74.800 / 125.376 | 19.246 / 77.365 / 129.238 | 21.443 |
| kafka | 512 | 10 | 11,092 [10,382–11,141] | 1.608 | 11.442 / 30.976 / 103.372 | 15.313 / 34.665 / 104.768 | 18.102 |
| noop | 16 | — | 10,458 [3,997–11,002] | 1.516 | — | 0.062 / 0.211 / 0.315 | 19.135 |
| noop | 128 | — | 13,334 [12,421–13,699] | 1.933 | — | 0.068 / 0.260 / 0.397 | 15.021 |
| noop | 512 | — | 14,189 [13,531–17,911] | 2.057 | — | 0.061 / 0.260 / 0.438 | 14.115 |

The independent reader found 200,000 matching bodies and keys per Kafka run, with no missing, duplicate or unexpected records. Kafka throughput spans the first to the last producer acknowledgment. The noop control measures throughput from the first to the last AMQP acknowledgment and does not write to Kafka.
