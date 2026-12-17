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

The independent reader found 200,000 matching bodies and keys per Kafka run, with no missing, duplicate or unexpected records. Kafka throughput spans the first to the last producer acknowledgment. The noop control measures throughput from the first to the last AMQP acknowledgment and does not write to Kafka.
