# Gateway backpressure goodput qualification

Candidate `2a7dbfb` vs baseline `02c3268a88bd8696a6754571b42eb1dc7ca8cdfe`. Source trees: `/tmp/fi-gateway-streaming-backpressure` and `/tmp/fi-gateway-jev-candidate`.

## Method

- Actual `GatewayHandler` served over loopback, with deterministic local HTTP/SSE provider: 25 ms pre-event delay, a content frame, `finish_reason=stop`, then `[DONE]`. No paid provider.
- Authenticated Muse and Hermes fake credentials. Requests use separate client identities and distinct models; no retries. Production shared-budget controller builder is exercised.
- Base policy: global 24, per-client 4. Meta override: per-client 16. Per-model limit 8, queue 64, per-client queue 32, admission deadline 3 s. The original baseline keeps its base-4 shared budget; candidate applies the scoped Meta-16 ceiling.
- Matrix: 3 runs per concurrency, levels 1, 2, 4, 6, 8, 12 and 20. Each mixed wave divides requests between Muse and Hermes. Focused burst: two runs with 20 Muse `muse-code` requests and 4 concurrent Hermes requests.
- Goodput counts only HTTP 200 responses containing both a valid terminal `finish_reason=stop` and `[DONE]`. Latency percentiles are request-level across the 3 repetitions; first-event and completion include terminal-valid responses only. Rejections and transport failures are separate.

## Mixed workload results

| Concurrency | Side | Median goodput (range), req/s | Terminal SSE | HTTP rejects | Client failures | Admission wait p50/p95/p99 ms | First event p50/p95/p99 ms | Completion p50/p95/p99 ms | Peak upstream active |
|---:|---|---:|---:|---:|---:|---|---|---|---:|
| 1 | baseline | 5.70 (5.53–8.69) | 3/3 | 0 | 0 | 0.265/0.294/0.297 | 170.237/178.242/178.953 | 174.432/180.067/180.568 | 1 |
| 1 | current | 5.80 (3.65–12.13) | 3/3 | 0 | 0 | 1.467/1.722/1.745 | 166.591/256.438/264.424 | 171.753/263.36/271.503 | 1 |
| 2 | baseline | 19.40 (14.89–19.52) | 6/6 | 0 | 0 | 0.247/0.726/0.85 | 101.694/132.447/132.993 | 102.548/133.532/134.03 | 2 |
| 2 | current | 17.22 (15.90–20.79) | 6/6 | 0 | 0 | 0.276/0.373/0.384 | 111.482/122.982/123.587 | 112.721/124.758/125.275 | 2 |
| 4 | baseline | 26.03 (18.50–27.82) | 12/12 | 0 | 0 | 0.198/0.505/0.782 | 143.896/212.032/213.89 | 145.142/214.204/215.567 | 4 |
| 4 | current | 20.14 (19.13–25.92) | 12/12 | 0 | 0 | 0.21/0.554/0.862 | 189.195/206.155/207.137 | 189.427/206.625/207.704 | 4 |
| 6 | baseline | 19.92 (7.78–25.30) | 18/18 | 0 | 0 | 0.269/1.375/2.633 | 279.476/763.148/765.641 | 281.379/766.686/768.113 | 6 |
| 6 | current | 25.12 (19.49–25.82) | 18/18 | 0 | 0 | 0.246/0.442/0.598 | 228.731/292.467/303.659 | 230.007/294.248/304.943 | 6 |
| 8 | baseline | 23.27 (19.51–28.64) | 24/24 | 0 | 0 | 0.161/0.306/0.47 | 326.98/400.909/401.611 | 331.733/404.772/404.877 | 8 |
| 8 | current | 22.04 (21.31–23.97) | 24/24 | 0 | 0 | 0.188/0.31/0.328 | 337.2/363.747/371.558 | 341.642/366.583/373.308 | 8 |
| 12 | baseline | 21.86 (20.17–23.23) | 24/36 | 12 | 0 | 0.11/0.179/0.192 | 341.28/390.048/393.727 | 342.058/390.467/394.491 | 8 |
| 12 | current | 32.44 (20.26–34.96) | 36/36 | 0 | 0 | 0.184/0.482/4.538 | 349.328/579.32/588.774 | 352.693/581.748/589.968 | 12 |
| 20 | baseline | 19.11 (13.61–34.48) | 24/60 | 36 | 0 | 0.0/0.443/0.499 | 398.721/576.449/584.332 | 401.47/577.969/585.262 | 8 |
| 20 | current | 23.33 (23.26–31.97) | 60/60 | 0 | 0 | 0.2/494.659/519.101 | 596.053/848.891/852.922 | 603.407/850.851/853.927 | 16 |

HTTP admission rejection details across the three runs:
- baseline: 48 rejections; codes `{'GATEWAY_AT_CAPACITY': 48}`; admission reasons `{'client_capacity': 48}`.
- current: 0 rejections; codes `{}`; admission reasons `{}`.

## Client attribution

| Concurrency | Side | Client | Valid SSE | HTTP rejects | Admission wait p50/p95/p99 ms | First event p50/p95/p99 ms | Completion p50/p95/p99 ms |
| 1 | baseline | muse | 3/3 | 0 | 0.265/0.294/0.297 | 170.237/178.242/178.953 | 174.432/180.067/180.568 |
| 1 | baseline | hermes | 0/0 | 0 | None/None/None | None/None/None | None/None/None |
| 1 | current | muse | 3/3 | 0 | 1.467/1.722/1.745 | 166.591/256.438/264.424 | 171.753/263.36/271.503 |
| 1 | current | hermes | 0/0 | 0 | None/None/None | None/None/None | None/None/None |
| 2 | baseline | muse | 3/3 | 0 | 0.239/0.817/0.868 | 101.31/127.489/129.816 | 102.142/128.711/131.073 |
| 2 | baseline | hermes | 3/3 | 0 | 0.255/0.262/0.262 | 102.078/130.025/132.509 | 102.954/131.035/133.531 |
| 2 | current | muse | 3/3 | 0 | 0.324/0.331/0.331 | 108.142/122.178/123.426 | 109.657/123.829/125.089 |
| 2 | current | hermes | 3/3 | 0 | 0.214/0.369/0.383 | 114.822/120.126/120.597 | 115.784/122.116/122.679 |
| 4 | baseline | muse | 6/6 | 0 | 0.199/0.218/0.218 | 142.019/210.822/213.648 | 143.322/213.155/215.357 |
| 4 | baseline | hermes | 6/6 | 0 | 0.193/0.694/0.819 | 149.034/204.28/208.962 | 150.175/207.409/211.729 |
| 4 | current | muse | 6/6 | 0 | 0.21/0.759/0.903 | 184.198/206.825/207.27 | 184.962/207.361/207.851 |
| 4 | current | hermes | 6/6 | 0 | 0.169/0.237/0.238 | 192.861/196.718/197.628 | 193.248/197.896/198.304 |
| 6 | baseline | muse | 9/9 | 0 | 0.256/0.914/1.061 | 293.135/764.798/765.971 | 293.777/767.63/768.302 |
| 6 | baseline | hermes | 9/9 | 0 | 0.275/2.182/2.794 | 265.948/746.245/746.363 | 270.979/750.762/751.172 |
| 6 | current | muse | 9/9 | 0 | 0.248/0.545/0.619 | 234.363/296.266/304.419 | 235.663/298.024/305.698 |
| 6 | current | hermes | 9/9 | 0 | 0.245/0.381/0.387 | 218.711/289.072/289.813 | 220.167/291.493/291.81 |
| 8 | baseline | muse | 12/12 | 0 | 0.161/0.402/0.495 | 329.877/401.411/401.685 | 334.038/404.824/404.891 |
| 8 | baseline | hermes | 12/12 | 0 | 0.161/0.277/0.298 | 316.692/393.909/394.967 | 323.224/402.204/404.261 |
| 8 | current | muse | 12/12 | 0 | 0.183/0.27/0.281 | 339.925/359.36/360.338 | 344.233/360.989/363.078 |
| 8 | current | hermes | 12/12 | 0 | 0.191/0.322/0.33 | 335.354/368.488/372.71 | 338.456/370.731/374.274 |
| 12 | baseline | muse | 12/18 | 6 | 0.139/0.187/0.193 | 349.539/383.455/385.932 | 352.062/385.312/386.543 |
| 12 | baseline | hermes | 12/18 | 6 | 0.088/0.163/0.168 | 340.749/392.454/394.204 | 341.309/393.084/395.018 |
| 12 | current | muse | 18/18 | 0 | 0.189/1.418/5.661 | 358.689/587.672/589.17 | 360.912/589.218/590.238 |
| 12 | current | hermes | 18/18 | 0 | 0.181/0.326/0.371 | 338.563/571.738/575.664 | 339.724/574.967/578.46 |
| 20 | baseline | muse | 12/30 | 18 | 0.0/0.399/0.429 | 397.475/580.052/585.286 | 400.081/581.292/586.142 |
| 20 | baseline | hermes | 12/30 | 18 | 0.0/0.477/0.515 | 407.073/571.089/575.624 | 408.809/573.845/577.375 |
| 20 | current | muse | 30/30 | 0 | 0.201/479.368/494.787 | 633.18/843.25/853.633 | 635.697/846.258/854.841 |
| 20 | current | hermes | 30/30 | 0 | 0.183/480.576/522.423 | 586.022/848.717/850.507 | 595.378/850.245/851.926 |

## Focused Muse 20 + Hermes 4 burst

| Side/run | Muse terminal SSE | Hermes terminal SSE | Total terminal SSE | HTTP rejects (code/reason) | Client failures | Admission wait p50/p95/p99 ms | Upstream peak active |
| baseline/1 | 4/20 | 4/4 | 8/24 | 16 (`{'GATEWAY_AT_CAPACITY': 16}` / `{'client_capacity': 16}`) | 0 | 0.0/0.194/0.2 | 8 |
| ↳ muse latency run 1 |  |  | 4/20 | 16 | 0.0/0.164/0.193 | 231.71/247.028/248.888 | 233.846/247.18/248.983 |
| ↳ hermes latency run 1 |  |  | 4/4 | 0 | 0.162/0.194/0.197 | 235.638/249.164/250.292 | 238.978/249.418/250.42 |
| baseline/2 | 4/20 | 4/4 | 8/24 | 16 (`{'GATEWAY_AT_CAPACITY': 16}` / `{'client_capacity': 16}`) | 0 | 0.0/0.383/2.488 | 8 |
| ↳ muse latency run 2 |  |  | 4/20 | 16 | 0.0/0.35/0.379 | 576.023/608.055/610.641 | 584.832/610.885/613.092 |
| ↳ hermes latency run 2 |  |  | 4/4 | 0 | 0.351/2.703/3.034 | 568.043/610.868/614.316 | 572.087/612.871/616.325 |
| current/1 | 20/20 | 4/4 | 24/24 | 0 (`{}` / `{}`) | 0 | 338.771/1556.074/1579.518 | 11 |
| ↳ muse latency run 1 |  |  | 20/20 | 0 | 837.294/1579.323/1579.529 | 1696.584/1960.316/1969.093 | 1707.839/1960.916/1970.301 |
| ↳ hermes latency run 1 |  |  | 4/4 | 0 | 5.146/22.422/24.464 | 842.874/886.391/886.918 | 1034.313/1108.201/1108.911 |
| current/2 | 20/20 | 4/4 | 24/24 | 0 (`{}` / `{}`) | 0 | 757.617/2161.964/2169.91 | 12 |
| ↳ muse latency run 2 |  |  | 20/20 | 0 | 1527.098/2168.815/2169.971 | 2321.761/2554.314/2558.848 | 2325.527/2556.487/2560.197 |
| ↳ hermes latency run 2 |  |  | 4/4 | 0 | 0.302/0.386/0.391 | 1570.137/1578.084/1578.457 | 1750.194/1777.234/1780.696 |

## Resource and integrity counters

- baseline: sampled process RSS peak 72.7 MiB; reservation/accounting anomalies 0; circuit openings 0; client failures 0.
- current: sampled process RSS peak 74.1 MiB; reservation/accounting anomalies 0; circuit openings 0; client failures 0.

## Interpretation and limits

- The reproduced defect is specifically the 4-request shared client ceiling overriding the Meta 16-request environment ceiling: baseline immediately returns `GATEWAY_AT_CAPACITY` with reason `client_capacity`; the candidate admits through the bounded queue under Meta-16 while retaining the global 24 cap.
- In the mixed concurrency-12 and -20 cases, baseline rejects 12/36 and 36/60 requests; candidate completes all 36/36 and 60/60 terminal SSEs. No candidate rejection, client failure, circuit opening, or reservation anomaly was observed.
- In the exact 20-Muse + 4-Hermes burst, candidate completes 24/24 in both runs; baseline completes 8/24 and rejects 16 Muse submissions immediately. Hermes completes 4/4 on both sides. Candidate Muse requests experience bounded queuing; Hermes requests also complete during the burst.
- Throughput and latency vary materially across repetitions, so the matrix supports the admission/rejection conclusion, not a general latency or service-capacity improvement claim. The mock is a local controlled provider and does not model external network, provider limits, or production traffic shape. RSS is process-wide sampled RSS including harness/runtime.
