# Production guard qualification appendix

Frozen candidate `ad79714fdf9ccbb9c833013fbf4f3a31fe0eecaf` vs baseline `02c3268a88bd8696a6754571b42eb1dc7ca8cdfe`. Shared guard checkout `/home/bamn/runaway_guard` at `ee3969adc03e1ad3fae7c13876873615e42a7844`.

## Scope and guard pin

- This is a dependency qualification pass: one matrix wave at each concurrency (1, 2, 4, 6, 8, 12, 20) plus two focused 20 Muse + 4 Hermes waves. The focused outputs from the earlier fallback-guard run remain in the separate initial report; this appendix does not overwrite them.
- Both source trees were started with `RUNAWAY_GUARD_HOME=/home/bamn/runaway_guard`. Every wave recorded `checkout:/home/bamn/runaway_guard`; no source tree fallback guard was used.
- Shared guard commit: `ee3969adc03e1ad3fae7c13876873615e42a7844`.
- Gateway config: global24; base client4; Meta-local client16; queue64; per-client queue32; deadline3s; model initial8 and ceiling8; retries disabled. The baseline shared budget remains4, while candidate shared budget matches Meta16.
- Actual GatewayHandler and deterministic loopback HTTP/SSE provider. Authenticated Muse/Hermes synthetic credentials; no paid upstream. A completed response must include `finish_reason=stop` and `[DONE]`.

## Matrix

| Concurrency | Side | Terminal SSE | Goodput req/s | HTTP rejects | Client failures | Admission p50/p95/p99 ms | First event p50/p95/p99 ms | Completion p50/p95/p99 ms | Shared peak/24 | Model peak/8 | Client peak/16 |
|---:|---|---:|---:|---:|---:|---|---|---|---:|---:|---:|
| 1 | baseline | 1/1 | 18.518 | 0 | 0 | 0.109/0.109/0.109 | 53.196/53.196/53.196 | 53.764/53.764/53.764 | 1/24 | 1/8 | 1/16 |
| 1 | current | 1/1 | 13.940 | 0 | 0 | 0.16/0.16/0.16 | 70.055/70.055/70.055 | 71.588/71.588/71.588 | 1/24 | 1/8 | 1/16 |
| 2 | baseline | 2/2 | 27.704 | 0 | 0 | 0.177/0.187/0.188 | 71.374/71.798/71.836 | 72.006/72.066/72.072 | 2/24 | 1/8 | 1/16 |
| 2 | current | 2/2 | 24.321 | 0 | 0 | 0.183/0.193/0.194 | 79.947/81.446/81.579 | 80.66/82.006/82.126 | 2/24 | 1/8 | 1/16 |
| 4 | baseline | 4/4 | 23.424 | 0 | 0 | 0.155/0.156/0.156 | 162.562/168.747/169.161 | 164.523/169.885/170.183 | 4/24 | 2/8 | 2/16 |
| 4 | current | 4/4 | 25.508 | 0 | 0 | 0.163/0.169/0.169 | 146.019/154.306/154.568 | 149.233/155.923/156.144 | 4/24 | 2/8 | 2/16 |
| 6 | baseline | 6/6 | 25.835 | 0 | 0 | 0.156/0.247/0.262 | 223.5/230.626/231.28 | 224.634/231.13/231.722 | 6/24 | 3/8 | 3/16 |
| 6 | current | 6/6 | 32.647 | 0 | 0 | 0.161/0.203/0.212 | 175.299/181.028/181.323 | 177.053/182.56/182.65 | 6/24 | 3/8 | 3/16 |
| 8 | baseline | 8/8 | 35.999 | 0 | 0 | 0.531/1.679/1.757 | 198.56/218.918/220.424 | 200.466/219.725/221.357 | 8/24 | 4/8 | 4/16 |
| 8 | current | 8/8 | 19.028 | 0 | 0 | 0.146/0.173/0.174 | 399.218/418.034/418.891 | 400.827/419.036/419.764 | 8/24 | 4/8 | 4/16 |
| 12 | baseline | 8/12 | 22.959 | 4 | 0 | 0.142/0.181/0.191 | 337.953/345.712/346.706 | 339.078/346.339/347.335 | 8/24 | 4/8 | 4/16 |
| 12 | current | 12/12 | 20.958 | 0 | 0 | 0.167/0.209/0.226 | 535.661/568.197/568.591 | 541.299/570.392/570.609 | 12/24 | 6/8 | 6/16 |
| 20 | baseline | 8/20 | 19.125 | 12 | 0 | 0.0/0.239/0.252 | 377.77/412.757/415.299 | 383.166/414.697/416.863 | 8/24 | 4/8 | 4/16 |
| 20 | current | 20/20 | 32.056 | 0 | 0 | 0.171/316.19/385.347 | 525.875/613.088/620.488 | 528.514/614.182/621.267 | 16/24 | 8/8 | 8/16 |

Admission rejections:
- baseline: 16; HTTP codes `{'GATEWAY_AT_CAPACITY': 16}`; reasons `{'client_capacity': 16}`.
- current: 0; HTTP codes `{}`; reasons `{}`.

## Focused Muse20 + Hermes4 burst

| Side/run | Muse valid | Hermes valid | Total | Rejects | Admission p50/p95/p99 ms | Shared peak/24 | Model peak/8 | Client peak/16 |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| baseline/1 | 4/20 | 4/4 | 8/24 | 16 `{'GATEWAY_AT_CAPACITY': 16}` `{'client_capacity': 16}` | 0.0/0.308/0.331 | 8/24 | 4/8 | 4/16 |
| ↳ muse latencies/1 |  |  | 4/20 | 16 | wait 0.0/0.167/0.303 | first 400.452/428.775/430.406 | completion 405.211/432.657/433.922 |  |  |
| ↳ hermes latencies/1 |  |  | 4/4 | 0 | wait 0.247/0.308/0.309 | first 424.596/435.564/436.513 | completion 427.091/437.314/437.992 |  |  |
| baseline/2 | 4/20 | 4/4 | 8/24 | 16 `{'GATEWAY_AT_CAPACITY': 16}` `{'client_capacity': 16}` | 0.0/0.199/0.223 | 8/24 | 4/8 | 4/16 |
| ↳ muse latencies/2 |  |  | 4/20 | 16 | wait 0.0/0.165/0.17 | first 369.248/384.762/386.754 | completion 372.344/386.371/387.967 |  |  |
| ↳ hermes latencies/2 |  |  | 4/4 | 0 | wait 0.194/0.225/0.228 | first 379.659/388.58/389.166 | completion 380.01/389.074/389.708 |  |  |
| current/1 | 20/20 | 4/4 | 24/24 | 0 `{}` `{}` | 176.864/520.394/529.796 | 12/24 | 8/8 | 8/16 |
| ↳ muse latencies/1 |  |  | 20/20 | 0 | wait 369.085/521.268/530.269 | first 569.794/686.412/689.294 | completion 575.36/687.675/690.253 |  |  |
| ↳ hermes latencies/1 |  |  | 4/4 | 0 | wait 0.219/0.275/0.283 | first 387.412/399.19/400.847 | completion 409.289/420.353/421.611 |  |  |
| current/2 | 20/20 | 4/4 | 24/24 | 0 `{}` `{}` | 197.091/677.405/682.804 | 12/24 | 8/8 | 8/16 |
| ↳ muse latencies/2 |  |  | 20/20 | 0 | wait 413.476/679.314/682.998 | first 729.797/877.354/881.15 | completion 738.8/878.827/882.098 |  |  |
| ↳ hermes latencies/2 |  |  | 4/4 | 0 | wait 0.203/0.283/0.291 | first 427.209/441.172/441.678 | completion 474.721/484.865/486.051 |  |  |

## Peak resource and integrity counters

- baseline: RSS 59.0 MiB; circuits opened 0; reservation anomalies 0; client failures 0.
- current: RSS 60.3 MiB; circuits opened 0; reservation anomalies 0; client failures 0.

## Result

- Baseline delivered 8/12 requests at concurrency12 and 8/20 at concurrency20, immediately rejecting excess work as `GATEWAY_AT_CAPACITY/client_capacity`. Candidate delivered every mixed matrix request at 12 and20.
- Both exact bursts: candidate completed 24/24 terminal SSEs; baseline completed 8/24 and rejected 16 Muse requests. Hermes completed 4/4 on both sides.
- Candidate observed global active peak16, per-model peak8, per-client peak8 in the mixed matrix; exact bursts peaked at shared global12 with Muse model/client8 and Hermes4. Every configured concurrency ceiling assertion passed.
- This is one matrix pass, so its goodput/latencies do not establish repeated-run performance. The two exact burst repetitions are consistent on admission outcomes. Mock-provider timings do not model external provider/network latency.
