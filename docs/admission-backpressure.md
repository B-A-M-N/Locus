# Admission backpressure and quota scopes

Admission uses each environment's local controller together with an optional
shared gateway budget. The global limit remains `max_concurrent_global` (24 in
the current deployment configuration); a scoped client override does not raise
or remove it.

When shared admission is enabled, `shared_admission_policy_config()` sets the
shared per-client ceiling to the maximum of the base value and all configured
environment-scoped per-client values. This allows a scoped grant such as Meta
16 to exceed a base client value of 4 across environments. Each environment's
local controller still enforces its own effective global, per-client, and
adaptive per-model caps, so the shared ceiling is an additional cross-controller
budget and does not grant an environment more local capacity.

Requests that encounter transient concurrency saturation can use the bounded
queue until their admission deadline. Expired and disconnected tickets are
withdrawn under the controller lock before release callbacks select work; the
same dequeue path releases the per-client queue slot exactly once. A release
from a controller sharing the gateway budget gives peer controllers their first
selection opportunity in rotating order, then retries the releasing controller's
own queue.
Queue-full responses include a bounded `retry_after_seconds` hint and identify
whether the gateway or the per-client queue bound was reached.

When a model's current dispatch cap is occupied and the controller has at least
three positive raw upstream service-time samples, admission estimates the wait
for matching queued work using a raw service-time EWMA and the dispatch cap. If
that estimate exceeds the request's remaining admission budget, the request is
rejected with `admission_deadline` and a bounded retry hint. This is a
conservative heuristic, not a completion guarantee: provider latency can change,
and the estimate does not account for every upstream scheduling effect. With no
service-time evidence, bounded queueing remains available. Local deadline
rejections do not alter model limits, circuits, or provider health.

Status reports the oldest queued-ticket age and per-model raw service-time EWMA
and sample count. The token-normalized latency used by the adaptive model
controller remains separate from the raw seconds used for this estimate.

This behavior governs admission only. It does not guarantee final completion
time, alter provider retry policy, or increase configured global capacity.
