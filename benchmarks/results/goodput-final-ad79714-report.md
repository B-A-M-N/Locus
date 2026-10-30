# Gateway admission qualification: aligned Meta 16

Candidate runtime `ad79714fdf9ccbb9c833013fbf4f3a31fe0eecaf` vs baseline `02c3268a88bd8696a6754571b42eb1dc7ca8cdfe`. The full matrix and focused burst used the frozen candidate and original baseline.

## Method

- Actual GatewayHandler on loopback with deterministic mock HTTP/SSE provider; 25 ms initial provider delay, content frame, `finish_reason=stop`, and `[DONE]`. No paid upstream.
- Two runs at each total concurrency: 1, 2, 4, 6, 8, 12, 20. Mixed requests split between authenticated Muse and Hermes clients on separate models. Two additional focused waves each contained 20 Muse `muse-code` requests plus 4 Hermes requests.
- Admission limits: gateway global 24; base per-client 4; Meta-local per-client 16; per-client queue 32; queue 64; admission deadline 3 s; retries disabled. Model initial limit and absolute ceiling are both 8.
- The baseline fixture uses its original shared client limit 4 while its Meta-local environment override remains 16. The candidate raises the shared client policy to match that scoped limit 16. This intentionally preserves the observed base/shared versus scoped contradiction on baseline.
- Latency percentiles are request-level across two runs. First-event and completion include only HTTP 200 SSE responses with both valid terminal markers. Admission wait includes logged accepted requests and rejections. Goodput is terminal-valid SSE completions divided by barrier-to-last-completion wave time.

## Mixed concurrency matrix

| Total concurrency | Side | Median goodput (range) req/s | Terminal SSE | HTTP rejects | Client failures | Admission p50/p95/p99 ms | First event p50/p95/p99 ms | Completion p50/p95/p99 ms | Peak shared active | Peak model | Peak client | Ceilings |
|---:|---|---:|---:|---:|---:|---|---|---|---:|---:|---:|---|
| 1 | baseline | 14.23 (14.07–14.39) | 2/2 | 0 | 0 | 0.24/0.296/0.301 | 69.433/69.696/69.719 | 69.903/70.389/70.432 | 1/24 | 1/8 | 1/16 | PASS |
| 1 | current | 15.06 (12.75–17.37) | 2/2 | 0 | 0 | 0.192/0.21/0.211 | 66.764/75.892/76.703 | 67.809/77.145/77.975 | 1/24 | 1/8 | 1/16 | PASS |
| 2 | baseline | 22.97 (16.37–29.58) | 4/4 | 0 | 0 | 0.153/0.159/0.159 | 90.547/119.734/120.48 | 91.97/121.089/121.719 | 2/24 | 1/8 | 1/16 | PASS |
| 2 | current | 15.78 (15.53–16.03) | 4/4 | 0 | 0 | 0.165/0.279/0.295 | 124.891/127.004/127.164 | 125.825/128.404/128.601 | 2/24 | 1/8 | 1/16 | PASS |
| 4 | baseline | 24.70 (20.24–29.15) | 8/8 | 0 | 0 | 0.148/0.212/0.233 | 158.883/193.967/195.545 | 160.421/195.913/196.803 | 4/24 | 2/8 | 2/16 | PASS |
| 4 | current | 17.63 (17.55–17.71) | 8/8 | 0 | 0 | 0.157/0.184/0.186 | 212.349/225.164/225.462 | 214.281/226.743/227.213 | 4/24 | 2/8 | 2/16 | PASS |
| 6 | baseline | 25.94 (22.10–29.77) | 12/12 | 0 | 0 | 0.147/0.17/0.171 | 223.571/267.013/268.779 | 224.899/268.414/270.243 | 6/24 | 3/8 | 3/16 | PASS |
| 6 | current | 27.57 (23.99–31.16) | 12/12 | 0 | 0 | 0.168/0.196/0.199 | 207.325/246.032/248.544 | 208.784/246.66/248.766 | 6/24 | 3/8 | 3/16 | PASS |
| 8 | baseline | 33.79 (29.89–37.70) | 16/16 | 0 | 0 | 0.198/0.75/1.984 | 209.139/260.897/264.986 | 210.659/262.508/265.89 | 8/24 | 4/8 | 4/16 | PASS |
| 8 | current | 31.51 (31.25–31.77) | 16/16 | 0 | 0 | 0.172/0.283/0.411 | 235.867/253.422/254.094 | 238.816/253.98/254.97 | 8/24 | 4/8 | 4/16 | PASS |
| 12 | baseline | 25.51 (19.33–31.69) | 16/24 | 8 | 0 | 0.117/0.2/0.217 | 289.831/410.435/411.069 | 291.724/411.307/412.21 | 8/24 | 4/8 | 4/16 | PASS |
| 12 | current | 29.65 (24.00–35.30) | 24/24 | 0 | 0 | 0.175/0.251/0.259 | 387.959/491.531/497.914 | 394.712/492.226/498.153 | 12/24 | 6/8 | 6/16 | PASS |
| 20 | baseline | 21.97 (21.16–22.79) | 16/40 | 24 | 0 | 0.0/0.21/0.465 | 334.826/373.466/373.662 | 337.92/375.787/377.141 | 8/24 | 4/8 | 4/16 | PASS |
| 20 | current | 26.93 (24.88–28.98) | 40/40 | 0 | 0 | 0.177/484.313/514.113 | 601.615/777.796/797.607 | 606.395/781.256/799.678 | 16/24 | 8/8 | 8/16 | PASS |

Admission rejections were:

- baseline: 32 total; HTTP codes `{'GATEWAY_AT_CAPACITY': 32}`; queue/admission reasons `{'client_capacity': 32}`.
- current: 0 total; HTTP codes `{}`; queue/admission reasons `{}`.

## Muse and Hermes attribution

| Concurrency | Side | Client | Valid SSE | HTTP rejects | Admission p50/p95/p99 ms | First event p50/p95/p99 ms | Completion p50/p95/p99 ms |
| 1 | baseline | muse | 2/2 | 0 | 0.24/0.296/0.301 | 69.433/69.696/69.719 | 69.903/70.389/70.432 |
| 1 | baseline | hermes | 0/0 | 0 | None/None/None | None/None/None | None/None/None |
| 1 | current | muse | 2/2 | 0 | 0.192/0.21/0.211 | 66.764/75.892/76.703 | 67.809/77.145/77.975 |
| 1 | current | hermes | 0/0 | 0 | None/None/None | None/None/None | None/None/None |
| 2 | baseline | muse | 2/2 | 0 | 0.158/0.159/0.159 | 93.654/117.965/120.126 | 94.594/119.148/121.33 |
| 2 | baseline | hermes | 2/2 | 0 | 0.145/0.149/0.149 | 89.578/111.965/113.955 | 91.24/114.09/116.121 |
| 2 | current | muse | 2/2 | 0 | 0.15/0.156/0.156 | 120.993/125.386/125.776 | 122.573/126.567/126.922 |
| 2 | current | hermes | 2/2 | 0 | 0.236/0.292/0.297 | 125.555/127.039/127.171 | 126.644/128.449/128.61 |
| 4 | baseline | muse | 4/4 | 0 | 0.154/0.226/0.236 | 160.974/194.415/195.634 | 162.141/195.583/196.737 |
| 4 | baseline | hermes | 4/4 | 0 | 0.143/0.159/0.161 | 157.843/188.999/190.044 | 159.567/192.367/193.552 |
| 4 | current | muse | 4/4 | 0 | 0.174/0.185/0.186 | 209.409/219.448/220.381 | 211.411/221.687/222.546 |
| 4 | current | hermes | 4/4 | 0 | 0.153/0.159/0.16 | 218.163/225.376/225.504 | 219.305/227.079/227.281 |
| 6 | baseline | muse | 6/6 | 0 | 0.152/0.171/0.171 | 221.897/253.141/254.17 | 223.444/254.705/255.844 |
| 6 | baseline | hermes | 6/6 | 0 | 0.145/0.161/0.162 | 224.954/268.217/269.019 | 226.567/269.661/270.492 |
| 6 | current | muse | 6/6 | 0 | 0.154/0.197/0.199 | 204.03/243.004/243.371 | 205.298/244.057/244.415 |
| 6 | current | hermes | 6/6 | 0 | 0.18/0.193/0.193 | 207.325/244.56/248.25 | 208.784/245.061/248.447 |
| 8 | baseline | muse | 8/8 | 0 | 0.183/1.565/2.147 | 209.139/263.623/265.531 | 210.659/264.557/266.3 |
| 8 | baseline | hermes | 8/8 | 0 | 0.207/0.233/0.235 | 206.548/253.436/257.385 | 209.824/255.783/260.036 |
| 8 | current | muse | 8/8 | 0 | 0.182/0.221/0.222 | 238.714/251.614/252.836 | 239.815/252.145/253.283 |
| 8 | current | hermes | 8/8 | 0 | 0.168/0.368/0.428 | 235.867/252.232/253.856 | 238.816/253.158/254.805 |
| 12 | baseline | muse | 8/12 | 4 | 0.117/0.177/0.178 | 297.764/410.857/411.153 | 300.15/411.909/412.331 |
| 12 | baseline | hermes | 8/12 | 4 | 0.129/0.212/0.218 | 287.724/404.303/406.585 | 289.867/407.339/408.03 |
| 12 | current | muse | 12/12 | 0 | 0.17/0.206/0.213 | 387.959/487.428/497.201 | 394.712/487.959/497.37 |
| 12 | current | hermes | 12/12 | 0 | 0.186/0.258/0.259 | 389.196/489.953/491.689 | 394.341/490.437/492.405 |
| 20 | baseline | muse | 8/20 | 12 | 0.0/0.328/0.514 | 337.138/364.81/371.67 | 339.755/366.433/373.465 |
| 20 | baseline | hermes | 8/20 | 12 | 0.0/0.17/0.177 | 329.329/370.746/373.118 | 332.589/374.381/376.859 |
| 20 | current | muse | 20/20 | 0 | 0.187/482.383/482.816 | 595.993/763.543/774.267 | 600.159/764.415/777.235 |
| 20 | current | hermes | 20/20 | 0 | 0.165/510.972/515.235 | 608.802/794.218/798.817 | 612.277/796.992/800.637 |

## Focused burst: 20 Muse + 4 Hermes

| Side/run | Muse valid | Hermes valid | Total valid | HTTP rejects | Admission p50/p95/p99 ms | Peak shared | Peak/model | Peak/client | Assertion |
|---|---:|---:|---:|---:|---|---:|---|---|---|
| baseline/1 | 4/20 | 4/4 | 8/24 | 16 `{'GATEWAY_AT_CAPACITY': 16}` / `{'client_capacity': 16}` | 0.0/0.255/0.278 | 8/24 | 4/8 | 4/16 | PASS |
| ↳ muse pcts/1 |  |  | 4/20 | 16 | 0.0/0.201/0.226 | 366.615/376.431/376.933 | 370.524/377.059/377.236 |  |  |  |  |
| ↳ hermes pcts/1 |  |  | 4/4 | 0 | 0.23/0.279/0.282 | 370.929/378.933/379.763 | 373.059/379.745/380.379 |  |  |  |  |
| baseline/2 | 4/20 | 4/4 | 8/24 | 16 `{'GATEWAY_AT_CAPACITY': 16}` / `{'client_capacity': 16}` | 0.0/0.245/0.9 | 8/24 | 4/8 | 4/16 | PASS |
| ↳ muse pcts/2 |  |  | 4/20 | 16 | 0.0/0.217/0.918 | 257.587/284.249/287.683 | 267.527/287.703/289.981 |  |  |  |  |
| ↳ hermes pcts/2 |  |  | 4/4 | 0 | 0.185/0.245/0.252 | 272.49/287.717/289.55 | 273.615/288.68/290.468 |  |  |  |  |
| current/1 | 20/20 | 4/4 | 24/24 | 0 `{}` / `{}` | 158.646/705.173/709.522 | 12/24 | 8/8 | 8/16 | PASS |
| ↳ muse pcts/1 |  |  | 20/20 | 0 | 412.069/708.549/709.577 | 743.163/914.272/915.73 | 746.567/915.297/916.34 |  |  |  |  |
| ↳ hermes pcts/1 |  |  | 4/4 | 0 | 0.677/1.437/1.539 | 375.889/401.57/405.08 | 423.412/452.376/454.446 |  |  |  |  |
| current/2 | 20/20 | 4/4 | 24/24 | 0 `{}` / `{}` | 285.773/805.91/808.14 | 12/24 | 8/8 | 8/16 | PASS |
| ↳ muse pcts/2 |  |  | 20/20 | 0 | 603.239/807.394/808.182 | 858.298/935.044/939.918 | 863.366/936.079/940.634 |  |  |  |  |
| ↳ hermes pcts/2 |  |  | 4/4 | 0 | 0.3/0.474/0.479 | 616.451/636.83/639.584 | 657.728/666.544/667.221 |  |  |  |  |

## Resource and correctness counters

- baseline: process RSS peak 67.6 MiB; reservation/accounting anomalies 0; circuit openings 0; client transport failures 0.
- current: process RSS peak 67.8 MiB; reservation/accounting anomalies 0; circuit openings 0; client transport failures 0.

## Interpretation and limits

- The baseline reproduces the scoped quota contradiction: Meta controller limit 16, shared client limit 4. At mixed concurrency 12 and 20, baseline returns 8 immediate `client_capacity` 503s out of 24 and 24 out of 40; candidate completes all requests.
- In both 20 Muse + 4 Hermes focused bursts, candidate completes 24/24 terminal-valid streams. Baseline completes 8/24 and returns 16 immediate 503s. Candidate Hermes completes 4/4 during both bursts while Muse work queues.
- Sampled active reservations and upstream activity stayed within global 24, model 8, client 16. No circuit opened, reservation anomaly, or client transport failure was observed.
- The runs show completed-goodput and rejection behavior under a local controlled upstream. Run-to-run throughput and latency vary; do not treat the numbers as a general production latency forecast. The mock does not model external network/provider limits. RSS is sampled process-wide, including Python runtime and harness.


**Guard availability note:** this initial ad79714 run used the worktree fallback shared guard, not the active checkout at `/home/bamn/runaway_guard`. See [the pinned-guard qualification appendix](goodput-guard-pinned-ad79714-appendix.md) and its separate raw JSON for the dependency-pinned pass.
