// The capacity the gateway reports.
//
// It owns the capacity text: the model admission limits and their reason,
// and the live gateway capacity the operator sees. It reads the numbers the
// gateway published; it never decides a limit.

import { $, count, duration, text, time } from "./state.js";

export function modelAdmissionText(admission) {
  if (!admission || admission.observed !== true) {
    return "Model admission capacity unavailable";
  }
  const active = count(admission.active);
  const limit = count(admission.concurrency_limit);
  const waiting = count(admission.queued ?? 0);
  const ceiling = admission.ceiling == null ? null : Number(admission.ceiling);
  const currentLimit = Number(admission.concurrency_limit);
  const effective = admission.effective_admission_ceiling == null
    ? null : Number(admission.effective_admission_ceiling);
  const cap = Number.isFinite(effective) && Number.isFinite(currentLimit)
    && effective < currentLimit
    ? `target ${limit} / ${count(ceiling)} · effective ${count(effective)}`
    : Number.isFinite(ceiling) && Number.isFinite(currentLimit) && currentLimit < ceiling
      ? `adaptive model cap ${limit} / ${count(ceiling)}`
      : `model cap ${limit}`;
  let result = `${active} active · ${cap} · ${waiting} queued`;
  const completedRate = Number(admission.completed_requests_per_second_last_60s);
  const tokenRate = Number(admission.successful_output_tokens_per_second_last_60s);
  const timeoutRate = Number(admission.queue_timeout_rate_last_60s);
  if (admission.completed_requests_per_second_last_60s != null && Number.isFinite(completedRate)) result += ` · ${completedRate.toFixed(3)} completed/s`;
  if (admission.successful_output_tokens_per_second_last_60s != null && Number.isFinite(tokenRate)) result += ` · ${count(tokenRate)} output tok/s`;
  if (admission.queue_timeout_rate_last_60s != null && Number.isFinite(timeoutRate)) {
    result += ` · ${count(admission.queue_timeouts_last_60s)} queue timeouts (${(timeoutRate * 100).toFixed(1)}%)`;
  }
  if (admission.output_token_evidence_coverage_last_60s != null) {
    result += ` · usage evidence ${(Number(admission.output_token_evidence_coverage_last_60s) * 100).toFixed(0)}%`;
  }
  if (admission.binding_constraint && admission.binding_constraint !== "none_observed") {
    result += ` · bound by ${text(admission.binding_constraint).replaceAll("_", " ")}`;
  }
  if (admission.floor_residency_alarm === true) result += " · floor residency alarm";
  const queuedPressure = Number(admission.queue_pressure_ratio);
  if (Number.isFinite(queuedPressure) && queuedPressure > 0) {
    result += ` · queue pressure ${queuedPressure.toFixed(2)}`;
  }
  if (admission.seconds_at_minimum != null) {
    result += ` · at minimum ${duration(Number(admission.seconds_at_minimum) * 1000)}`;
  }
  if (admission.recommended_limit != null
      && Number(admission.recommended_limit) !== currentLimit) {
    result += ` · planner recommends ${count(admission.recommended_limit)}`;
  }
  const decisionReason = admission.last_capacity_decision?.reason;
  if (decisionReason) result += ` · ${text(decisionReason).replaceAll("_", " ")}`;
  if (admission.capacity_mutation_authority) {
    result += ` · authority ${text(admission.capacity_mutation_authority).replaceAll("_", " ")}`;
  }
  if (admission.recovery_block_reason) {
    result += ` · recovery ${text(admission.recovery_block_reason).replaceAll("_", " ")}`;
  }
  if (admission.adaptive_frozen === true) result += " · adaptive changes frozen";
  if (admission.operator_override_limit != null) {
    const remaining = Number(admission.operator_override_remaining_seconds);
    result += ` · operator target ${count(admission.operator_override_limit)}`
      + (Number.isFinite(remaining) ? ` (${duration(remaining * 1000)} remaining)` : "");
  }
  if (admission.paused === true) {
    const reason = text(admission.pause_reason, "provider throttle").replaceAll("_", " ");
    const remaining = Number(admission.paused_remaining_seconds);
    result += ` · paused: ${reason}${Number.isFinite(remaining) && remaining > 0
      ? ` for ${duration(remaining * 1000)}` : ""}`;
  }
  return result;
}

export function renderLiveActivity(runtime, generatedAt) {
  const capacity = runtime.runtime_capacity || {};
  const workers = capacity.worker_pool || {};
  const target = $("traffic-live");
  if (!target) return;
  if (workers.available !== true) {
    target.textContent = "Live gateway capacity unavailable · waiting for authenticated status";
    target.dataset.state = "unknown";
    return;
  }
  target.dataset.state = workers.saturated ? "busy" : "live";
  target.textContent = `Live gateway · execution ${count(workers.active)} / ${count(workers.limit)} · ingress ${count(workers.active_ingress)} / ${count(workers.ingress_limit)} (${count(workers.waiting_ingress)} waiting) · handlers ${count(workers.handlers)} / ${count(workers.handler_limit)} · control ${count(workers.control_handlers)} / ${count(workers.control_handler_limit)} · admitted streams ${count(capacity.admitted_inflight_streams)} · admission waiters ${count(workers.waiting_admission_handlers)} · execution waiters ${count(workers.waiting_for_worker)} · overload rejections ${count(workers.overload_rejections)} · refreshed ${time(generatedAt)}`;
}
