"""Process-owned batch service and native-supervisor lifecycle."""

from __future__ import annotations

import inspect
import logging
import threading
from typing import Any, Callable, Dict, Optional


def _accepts_keyword(callable_obj: Any, name: str) -> bool:
    """Whether an injected factory accepts one optional recovery keyword."""
    try:
        parameters = inspect.signature(callable_obj).parameters
    except (TypeError, ValueError):
        return False
    parameter = parameters.get(name)
    if (parameter is not None and parameter.kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY)):
        return True
    return any(parameter.kind is inspect.Parameter.VAR_KEYWORD
               for parameter in parameters.values())


class BatchRuntimeOwner:
    """Own one batch store/service and its native recovery supervisor.

    The runtime owns this object in production. It owns initialization and
    recovery ordering, while ``BatchJobStore`` owns durable transactions and
    ``NativeBatchSupervisor`` owns its polling threads.
    """

    def __init__(self) -> None:
        from gateway.batch.provider_capacity import ProviderCapacityOwner

        self._condition = threading.Condition(threading.RLock())
        self._initializing = False
        self._initializer_thread: Optional[int] = None
        self._candidate: Any = None
        self.service: Any = None
        self.supervisor: Any = None
        self.provider_capacity = ProviderCapacityOwner()

    def get_service(
        self,
        *,
        store_path: str,
        generation: Any,
        policy: Dict[str, Any],
        executor_factory: Any,
    ) -> Any:
        """Return the singleton service, reconciling before polling."""
        if (self.service is not None and getattr(
                getattr(self.service, "store", None), "database_path", None)
                == store_path):
            return self.service

        initializer_thread = threading.get_ident()
        with self._condition:
            while True:
                if (self.service is not None and getattr(
                        getattr(self.service, "store", None),
                        "database_path", None) == store_path):
                    return self.service
                if self._initializing:
                    if self._initializer_thread == initializer_thread:
                        if self._candidate is not None:
                            return self._candidate
                    self._condition.wait()
                    continue
                self._initializing = True
                self._initializer_thread = initializer_thread
                self._candidate = None
                break

        previous_supervisor = self.supervisor
        supervisor = previous_supervisor
        service = None
        try:
            from gateway.batch.service import BatchSubmissionService
            from gateway.batch.store import BatchJobStore

            store = BatchJobStore(database_path=store_path)
            service = BatchSubmissionService(
                store, provider_capacity=self.provider_capacity)
            accounting = getattr(generation, "accounting_service", None)
            guard = getattr(accounting, "guard", None) if accounting else None
            try:
                store.reconcile_interrupted(
                    budget_guard=guard, accounting_service=accounting)
            except Exception:
                logging.getLogger(__name__).exception(
                    "failed to reconcile interrupted batch jobs")
                raise

            if supervisor is None:
                from gateway.batch.supervisor import NativeBatchSupervisor
                supervisor = NativeBatchSupervisor()
            with self._condition:
                self._candidate = service

            # Recovery executor construction receives the candidate directly.
            # It must not rediscover the service through get_service() while
            # service publication is still waiting for the recovery scan.
            recovery_executor_factory = executor_factory
            if callable(executor_factory):
                accepts_batch_service = _accepts_keyword(
                    executor_factory, "batch_service")

                def recovery_executor_factory(**kwargs):
                    if accepts_batch_service:
                        kwargs["batch_service"] = service
                    return executor_factory(**kwargs)

            if generation is not None and supervisor is not None:
                if hasattr(supervisor, "start_recovery_loop"):
                    supervisor.start_recovery_loop(
                        store, generation, policy=policy,
                        executor_factory=recovery_executor_factory,
                        scan_interval=float(policy.get(
                            "supervisor_scan_interval_seconds", 5.0)),
                    )
                else:
                    supervisor.resume_recovered_jobs(
                        store, generation, policy=policy,
                        executor_factory=recovery_executor_factory,
                    )

            with self._condition:
                self.service = service
                self.supervisor = supervisor
                self._candidate = None
                self._initializing = False
                self._initializer_thread = None
                self._condition.notify_all()
            return service
        except Exception as exc:
            if previous_supervisor is None and supervisor is not None:
                try:
                    supervisor.stop()
                except Exception:
                    pass
            with self._condition:
                self._candidate = None
                self._initializing = False
                self._initializer_thread = None
                self._condition.notify_all()
            logging.getLogger(__name__).error(
                "failed to initialize batch runtime: %s", exc)
            raise

    def refresh(
        self,
        *,
        enabled: bool,
        store_path: str,
        generation: Any,
        policy: Dict[str, Any],
        executor_factory: Any,
    ) -> None:
        """Apply the active generation's batch polling policy."""
        if enabled:
            service = self.get_service(
                store_path=store_path, generation=generation,
                policy=policy, executor_factory=executor_factory)
            supervisor = self.supervisor
            if (supervisor is not None
                    and hasattr(supervisor, "start_recovery_loop")):
                supervisor.start_recovery_loop(
                    service.store, generation, policy=policy,
                    executor_factory=executor_factory,
                )
            return
        self.shutdown(timeout=2.0)

    def shutdown(self, timeout: float = 2.0) -> None:
        """Stop the process-owned supervisor within the caller's budget."""
        supervisor = self.supervisor
        if supervisor is not None and hasattr(supervisor, "stop"):
            supervisor.stop(timeout=timeout)


_legacy_lock = threading.Lock()


def runtime_owner(runtime: Any, legacy_owner: Any = None) -> BatchRuntimeOwner:
    """Get the runtime owner, with a narrow direct-fixture compatibility path."""
    if runtime is not None:
        owner = getattr(runtime, "batch_runtime_owner", None)
        if isinstance(owner, BatchRuntimeOwner):
            return owner
        with _legacy_lock:
            owner = getattr(runtime, "batch_runtime_owner", None)
            if not isinstance(owner, BatchRuntimeOwner):
                owner = BatchRuntimeOwner()
                runtime.batch_runtime_owner = owner
            return owner
    if isinstance(legacy_owner, BatchRuntimeOwner):
        return legacy_owner
    if legacy_owner is not None:
        with _legacy_lock:
            owner = getattr(legacy_owner, "_legacy_batch_runtime_owner", None)
            if not isinstance(owner, BatchRuntimeOwner):
                owner = BatchRuntimeOwner()
                setattr(legacy_owner, "_legacy_batch_runtime_owner", owner)
            return owner
    return BatchRuntimeOwner()
