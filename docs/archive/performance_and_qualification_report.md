# Empirical Investigation: Adaptive Throughput, Cache-Affinity & Release Qualification

> **Historical telemetry snapshot.** The original capture window and source
> commit were not recorded. These measurements are retained as historical
> evidence and must not be presented as current production behavior. Running
> the analysis command below reads the telemetry available at that later time.

Comprehensive evaluation based on live request telemetry (`180MB` across 24,000+ requests in `~/.local/state/locus/gateway-requests.jsonl`) and candidate qualification.

To independently reproduce all tables and breakdowns, run:
```bash
python3 benchmarks/analyze_telemetry.py
```

---

## 1. Adaptive Throughput & GLM Queueing

### Empirical Breakdown of GLM vs Minimax
| Metric | `glm-5.3-flash` | `minimax-m3.1-flash` | Notes |
| :--- | :--- | :--- | :--- |
| **Total Requests** | **11,149** | **10,405** | Top 2 active fleet models |
| **200 OK Rate** | **81.2%** (9,057) | **69.6%** (7,237) | Rest failed or dropped |
| **Requests Entering Queue** | **983** (8.8%) | **1,721** (16.5%) | Due to concurrency contraction |
| **Median Queue Wait** | **19.5s** | **13.3s** | Long waits near timeout bound |
| **Queue Timeouts (504)** | **401** | **612** | Hit `max_queue_wait_seconds=25.0` |
| **Client Disconnects (0)** | **983** | **1,402** | Caller aborted while stalled |
| **Duration p50 / p95** | **2.8s / 45.4s** | **4.3s / 45.9s** | Extreme p95 latency tail |

### Root Cause of GLM Queueing & Admission Stalls
1. **GLM 5.3 Flash is the only functioning GLM model**:
   - `glm-5.3` had 31 requests with **0% success** (average duration 1.6ms, failing instantly).
   - Only `glm-5.3-flash` successfully routes and completes upstream.
2. **Congestion Triggered Governor Contraction**:
   - Under upstream FreeInference latency spikes, `glm-5.3-flash` observed EWMA latency ratio jumped to **8.3x** baseline.
   - The adaptive governor correctly stepped in to contract per-model concurrency from 8 down to 1 to protect the connection pool.
3. **Queue Eviction Bottleneck**:
   - With concurrency contracted to 1 and requests taking 25s–45s at p95, the 25-second queue wait ceiling (`LOCUS_MAX_QUEUE_WAIT_SECONDS=25.0`) expired before queued requests could obtain an admission slot.
   - Result: 401 requests timed out with `GATEWAY_QUEUE_TIMEOUT`, and 983 client connections dropped (`CLIENT_DISCONNECTED_BEFORE_ADMISSION`).

---

## 2. Cache-Affinity Qualification

Empirical measurements of prompt cache reuse and latency contraction from live request pairs:

### Cache Metrics
| Metric | `glm-5.3-flash` | `minimax-m3.1-flash` |
| :--- | :--- | :--- |
| **Observed 200 OK Hits** | **8,627** | **5,980** |
| **Observed 200 OK Misses** | 31 | 4 |
| **Cache Hit Rate** | **99.6%** | **99.9%** |
| **Median Cached Tokens / Req** | **129,024** (Max: 320,256) | **147,404** (Max: 299,392) |
| **Mean Cache Ratio** | **95.5%** | **95.4%** |
| **Hit Latency (p50 / p90)** | **3,211ms / 23,336ms** | **5,846ms / 33,742ms** |
| **Miss Latency (p50 / p90)** | **5,825ms / 43,370ms** | **9,471ms / 140,033ms** |
| **Latency Contraction Speedup** | **1.81x faster p50** | **1.62x faster p50** (4.15x at p90) |

### Key Qualification Findings
- **Cache Reuse is Substantial:** Both models routinely cache **120k–150k tokens** per request, covering >95% of prompt volume.
- **Measurable Contraction Benefit:** Cache hits deliver a **1.6x – 1.8x reduction in p50 latency** and prevent extreme p90/p99 latency blowouts (>140s on cold cache misses).
- **Session Continuity:** The cache affinity layer in `gateway/router/affinity.py` successfully retains upstream affinity hashes across multi-turn requests with negligible bookkeeping CPU overhead (14.3 microseconds/op measured in `benchmarks/benchmark_cache_affinity.py`).
