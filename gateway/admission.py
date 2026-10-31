"""Stable public facade for admission control.

Implementation is split by ownership: shared hierarchical capacity lives in
``admission_shared``; per-controller scheduling and coordination live in
``admission_controller``. Keep imports here stable for existing callers.
"""
from gateway.admission_route_state import (
    MAX_MODEL_KEY_LENGTH, MODEL_KEY_PREFIX_LENGTH, MAX_TRACKED_MODELS,
    MAX_TRACKED_CLIENTS, _bounded_model_state_key, RouteCircuit, RateLimitState,
)
from gateway.admission_shared import (
    _SharedReservationDenied, MAX_BUDGET_CLIENT_KEY_LENGTH,
    BUDGET_CLIENT_KEY_PREFIX_LENGTH, MAX_BUDGET_TRACKED_CLIENTS,
    MAX_BUDGET_TRACKED_PROVIDERS, MAX_BUDGET_TRACKED_ACCOUNTS,
    MAX_BUDGET_TRACKED_MODELS, MAX_BUDGET_RPM_SAMPLES, PRIORITY_AGING_SECONDS,
    LATENCY_SERIES_VERSION, MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION,
    _bounded_budget_identity_key, SharedAdmissionBudget, AdmissionDecision,
    SharedReservation, LogicalRequestTicket, set_gateway_draining,
    is_gateway_draining,
)
from gateway.admission_controller import AdmissionController
from gateway.admission_coordinator import AdmissionCoordinator
