Each setting ran three times with 200,000 messages per run. Values are medians of the three runs. Brackets show the minimum and maximum throughput.

| Mode | In flight | Linger (ms) | Messages/s [range] | MB/s | Kafka p50 / p95 / p99 (ms) | Bridge p50 / p95 / p99 (ms) | Drain (s) |
|:--|--:|--:|--:|--:|--:|--:|--:|
| kafka | 16 | 0 | 1,833 [1,796–2,070] | 0.266 | 4.601 / 17.469 / 41.524 | 4.690 / 17.660 / 41.710 | 109.189 |
| kafka | 16 | 10 | 1,064 [1,050–1,089] | 0.154 | 12.693 / 15.767 / 23.780 | 13.452 / 16.844 / 25.336 | 187.977 |
| kafka | 128 | 0 | 6,789 [6,499–7,824] | 0.984 | 9.497 / 32.071 / 53.493 | 9.789 / 32.535 / 54.122 | 29.497 |
| kafka | 128 | 10 | 8,055 [8,049–8,194] | 1.168 | 9.266 / 13.960 / 22.961 | 11.720 / 16.649 / 25.248 | 24.896 |
| kafka | 512 | 0 | 9,204 [8,953–9,707] | 1.335 | 16.808 / 53.739 / 82.536 | 18.812 / 57.440 / 85.505 | 22.018 |
| kafka | 512 | 10 | 15,436 [11,359–16,207] | 2.238 | 9.435 / 20.090 / 59.269 | 13.613 / 26.128 / 66.062 | 13.008 |
| noop | 16 | — | 12,613 [9,596–12,671] | 1.829 | — | 0.057 / 0.185 / 0.282 | 15.869 |
| noop | 128 | — | 13,995 [9,516–16,401] | 2.029 | — | 0.074 / 0.232 / 0.364 | 14.316 |
| noop | 512 | — | 18,311 [15,954–19,644] | 2.655 | — | 0.057 / 0.216 / 0.314 | 10.932 |

The independent reader found 200,000 matching bodies and keys per Kafka run, with no missing, duplicate or unexpected records. Kafka throughput spans the first to the last producer acknowledgment. The noop control measures throughput from the first to the last AMQP acknowledgment and does not write to Kafka.
