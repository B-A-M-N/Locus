"""Compatibility facade for gateway request lifecycle policy and state."""
from gateway.lifecycle_types import (
    ExecutionOutcome, IllegalTransition, LEGAL_TRANSITIONS, LifecycleError,
    PhysicalAttempt, ReplayBlocked, RequestState, RetryDecision, SelectionPinned,
    TerminalAlreadyRecorded, TransitionRecord, _TERMINAL_STATES,
)
from gateway.lifecycle_request import LogicalRequest
from gateway.lifecycle_coordinator import LifecycleCoordinator
from gateway.lifecycle_retry import retry_delay, retryable_failure

__all__ = [
    "ExecutionOutcome", "IllegalTransition", "LEGAL_TRANSITIONS",
    "LifecycleCoordinator", "LifecycleError", "LogicalRequest",
    "PhysicalAttempt", "ReplayBlocked", "RequestState", "RetryDecision",
    "SelectionPinned", "TerminalAlreadyRecorded", "TransitionRecord",
    "_TERMINAL_STATES", "retry_delay", "retryable_failure",
]
