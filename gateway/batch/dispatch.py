"""Background thread launchers for batch-owned execution work."""
from __future__ import annotations

import sys
import threading
import traceback
from typing import Any, Callable, Mapping, Sequence

from gateway.batch.job import BatchJobState


def dispatch_native_job(job_id: str, executor: Any, *, model: str,
                        endpoint: str = "chat", supervisor: Any = None) -> None:
    """Launch one durable native submit/poll state machine without retries."""
    def run() -> None:
        try:
            provider = str(getattr(executor, "store", None) and
                           executor.store.get_job(job_id).provider or "")
            if provider == "anthropic":
                executor.submit(job_id)
            elif provider == "openai":
                executor.submit(job_id, model=model)
            else:
                executor.submit(job_id, model=model, endpoint=endpoint)
            executor.poll_until_terminal(job_id)
        except Exception:
            print(f"native batch dispatch failed for job {job_id}: "
                  f"{traceback.format_exc(limit=3)}", file=sys.stderr)
        finally:
            if (supervisor is not None
                    and hasattr(supervisor, "untrack_poll")):
                supervisor.untrack_poll(job_id)

    thread = threading.Thread(
        target=run, name=f"batch-native-{job_id[:12]}", daemon=True)
    if supervisor is not None:
        supervisor.track_poll(job_id, thread)
    thread.start()


def dispatch_gateway_managed_job(
        job_id: str, requests: Sequence[Mapping[str, Any]], *, service: Any,
        execution_resolver: Callable, admission_controller: Any,
        priority: int, client: str, provider: str,
        provider_profile: Any = None,
        capacity_mode: str = "python", go_authority: Any = None,
        environment: str = "", runtime_generation: int = 0,
        policy_generation: int = 0) -> None:
    """Launch bounded gateway-managed execution and preserve terminal state."""
    max_concurrency = 1
    max_background_inflight = None
    profile_limit = getattr(provider_profile, "max_background_inflight", None)
    if profile_limit:
        max_concurrency = max(1, profile_limit)
        max_background_inflight = profile_limit

    def run() -> None:
        try:
            service.run_gateway_managed(
                job_id, requests=requests,
                execution_resolver=execution_resolver,
                admission_controller=admission_controller,
                priority=priority, client=client,
                max_concurrency=max_concurrency,
                provider=provider,
                max_background_inflight=max_background_inflight,
                capacity_mode=capacity_mode,
                go_authority=go_authority,
                environment=environment,
                runtime_generation=runtime_generation,
                policy_generation=policy_generation)
        except Exception:
            # The service normally marks failure itself. Keep a durable
            # terminal transition if an exception escapes that owner.
            print(f"batch dispatch failed for job {job_id}: "
                  f"{traceback.format_exc(limit=3)}", file=sys.stderr)
            try:
                current = service.store.get_job(job_id)
                if (current is not None and current.state not in (
                        BatchJobState.COMPLETED, BatchJobState.FAILED,
                        BatchJobState.CANCELLED)):
                    service.store.update_state(job_id, BatchJobState.FAILED)
            except Exception:
                pass

    thread = threading.Thread(
        target=run, name=f"batch-{job_id[:12]}", daemon=True)
    thread.start()
