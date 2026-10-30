# Latest candidate burst smoke

Candidate `90ff5c6f6d24ab0ee468b997d3968d9e98e5023f` vs baseline `02c3268a88bd8696a6754571b42eb1dc7ca8cdfe`. This was a focused follow-up after the full matrix in `goodput-report.md` (candidate `2a7dbfb`). It repeats the 20 Muse `muse-code` + 4 Hermes burst twice per side.

All candidate waves returned 24/24 terminal-valid SSE responses, with no rejection, client failure, circuit opening, or reservation anomaly. Each baseline wave returned 8/24 terminal-valid SSE responses and 16 immediate `503 GATEWAY_AT_CAPACITY` responses with `client_capacity` reason. Hermes completed 4/4 in every wave; baseline Muse completed 4/20 while candidate Muse completed 20/20.

Latency figures below are p50/p95/p99 milliseconds, reported separately by authenticated client identity. They come from successful terminal SSE responses for first-event/completion, and from all requests with an admission record for queue wait.

| Candidate run | Client | Admission wait | First event | Completion |
|---:|---|---|---|---|
| 1 | Muse (20) | 1495.462 / 2143.717 / 2261.641 | 2669.239 / 3240.227 / 3258.026 | 2690.335 / 3244.774 / 3261.295 |
| 1 | Hermes (4) | 1.057 / 44.086 / 50.123 | 1702.402 / 1767.834 / 1774.260 | 1796.831 / 1851.557 / 1857.329 |
| 2 | Muse (20) | 1189.870 / 2078.571 / 2172.143 | 2475.475 / 3095.081 / 3149.799 | 2497.976 / 3095.955 / 3155.077 |
| 2 | Hermes (4) | 30.953 / 89.204 / 93.108 | 1119.820 / 1295.768 / 1305.173 | 1294.601 / 1647.160 / 1661.262 |

The qualification uses a deterministic loopback SSE provider and synthetic credentials. It confirms admission behavior and local stream completion; it does not estimate external provider latency or production traffic performance.
