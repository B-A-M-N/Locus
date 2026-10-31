# Admission backpressure and quota scopes

Admission uses each environment's local controller together with an optional
shared gateway budget. The configured default global limit is
`max_concurrent_global` (64); it is the hard aggregate ceiling, while provider
limits can reserve independent capacity beneath it. A scoped client override
does not raise or remove the gateway ceiling.

When shared admission is enabled, `shared_admission_policy_config()` sets the
shared per-client ceiling to the maximum of the base value and all configured
environment-scoped per-client values. This allows a scoped grant such as Meta
16 to exceed a base client value across environments. Each environment's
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

This behavior governs admission only. It does not predict completion time,
alter provider retry policy, or increase configured global capacity.
