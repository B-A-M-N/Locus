"""Coordinates the stages of one logical gateway request."""
from __future__ import annotations

from typing import Any

from gateway.runtime.coordinator_credentials import CoordinatorCredentialsMixin
from gateway.runtime.coordinator_admission import AdmissionHolder
from gateway.runtime.coordinator_accounting import (
    CoordinatorAccountingMixin,
)
from gateway.runtime.coordinator_execution import CoordinatorExecutionMixin
from gateway.runtime.coordinator_preparation import CoordinatorPreparationMixin
from gateway.runtime.coordinator_settlement import CoordinatorSettlementMixin
from gateway.runtime.coordinator_support import (
    LogicalOutcome, physical_attempt_id, new_downstream_commit_state,
    downstream_output_committed, map_admission_rejection, _attempt_category,
)

class RequestCoordinator(
    CoordinatorPreparationMixin,
    CoordinatorAccountingMixin,
    CoordinatorCredentialsMixin,
    CoordinatorExecutionMixin,
    CoordinatorSettlementMixin,
):
    AdmissionHolder = AdmissionHolder
    _CAPACITY_REASONS = CoordinatorCredentialsMixin._CAPACITY_REASONS
    _RETRY_DECISION_FOR_ABANDON_CODE = (
        CoordinatorCredentialsMixin._RETRY_DECISION_FOR_ABANDON_CODE)
    _PINNED_BINDINGS = (
        "environments",
        "admission_controllers",
        "admission_controller",
        "principal_resolver",
        "model_router",
        "provider_adapter",
        "environment_adapters",
        "adapter_terminal_detection",
        "operational_views",
        "health_service",
        "lifecycle_v2",
        "coordinator_execute",
        "accounting_service",
        "uncertain_attempts",
    )


    def __init__(self, handler: Any, *, application: Any = None):
        if (application is not None
                and getattr(application, "runtime", None) is None):
            raise RuntimeError(
                "serving gateway application has no initialized runtime")
        self.handler = handler
        # Production HTTP callers pass the immutable application reference
        # from their server. Directly constructed fixture coordinators may
        # omit it and use the legacy adoption path during migration.
        self.application = application
