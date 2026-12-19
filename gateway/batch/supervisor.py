"""Process-owned supervisor for native batch polling and restart recovery.

Enumerates resumable native batch jobs at startup (jobs in QUEUED or RUNNING
state with a verified upstream batch id), re-authorizes permissions through
the active generation's authenticated principal resolver, and resumes polling
existing upstream IDs without duplicate submission.

Authorization policy for recovered jobs:
Restart recovery performs permission revalidation against the current generation's
security policy, using the client's configured permission grants via
`resolve_authenticated(job.client, credential_id=f"recovery:{job.client}")`. It
does not require re-presentation of the client's original HTTP authorization
credential (which is not persisted at rest for security), but strictly verifies
that the client identity remains recognized and permitted for the target provider
and account under the current policy (`executor.validate_enablement(job)`).
Self-declared cooperative identity fallbacks are strictly prohibited.
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable, Dict, Optional, Set

from gateway.batch.job import BatchExecutionMode, BatchJobRecord, BatchJobState

logger = logging.getLogger(__name__)


class NativeBatchSupervisor:
    """Single process-owned supervisor for native batch background polling."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._active_polls: Dict[str, threading.Thread] = {}
        self._launching: Set[str] = set()
        self._failure_counts: Dict[str, int] = {}
        self._next_retry_at: Dict[str, float] = {}
        self._stop_event = threading.Event()
        self._loop_thread: Optional[threading.Thread] = None
        self._loop_params: Dict[str, Any] = {}

    def _prune_dead_polls_locked(self) -> None:
        """Prune inactive poll threads from tracking map under lock."""
        dead = [jid for jid, t in self._active_polls.items() if not t.is_alive()]
        for jid in dead:
            self._active_polls.pop(jid, None)

    @property
    def active_job_ids(self) -> Set[str]:
        with self._lock:
            self._prune_dead_polls_locked()
            return set(self._active_polls.keys())

    def is_polling(self, job_id: str) -> bool:
        with self._lock:
            self._prune_dead_polls_locked()
            return job_id in self._active_polls

    def track_poll(self, job_id: str, thread: threading.Thread) -> None:
        with self._lock:
            self._prune_dead_polls_locked()
            self._active_polls[job_id] = thread

    def untrack_poll(self, job_id: str) -> None:
        """Explicitly unregister a completed or aborted poll thread."""
        with self._lock:
            self._active_polls.pop(job_id, None)

    def _is_client_eligible(
        self,
        client: str,
        generation: Any,
        policy: Dict[str, Any],
    ) -> bool:
        """Verify that the stored client owner remains registered, authorized, and unrevoked.

        Fail-closed rules:
        1. If batch client policy explicitly denies the client ("deny"), refuse recovery.
        2. Credential eligibility:
           In authenticated identity mode, credential registration is strictly required:
           - The client MUST have an active static credential in `config.client_credentials`, OR
           - An active (unrevoked) application key in `client_key_store_path`.
           Permission grants (`_permission_sets` / `client_permissions`) are authorization
           rules and do NOT establish credential registration.
           If the key store is configured and unreadable/unavailable when needed to establish
           eligibility, fail closed (distinguishing unavailable from revoked).
           If all keys for the client in the key store are revoked and no static credential exists,
           refuse recovery (revoked).
        3. Authorization grants:
           If client permissions are configured, the client MUST have an active (non-empty)
           permission grant.
        """
        # 1. Explicit batch policy denial
        client_batch_perms = policy.get("client_permissions", {}) or {}
        if client_batch_perms.get(client) == "deny":
            logger.info("client %s explicitly denied by batch policy", client)
            return False

        cfg = getattr(generation, "config", None)
        pr = getattr(generation, "principal_resolver", None)
        mode = getattr(cfg, "client_identity_mode", "cooperative") if cfg else "cooperative"

        # Check static credentials
        static_creds = getattr(cfg, "client_credentials", ()) if cfg else ()
        has_static_credential = any(getattr(c, "name", None) == client for c in static_creds)

        # Check client key store
        key_store_path = getattr(cfg, "client_key_store_path", "") if cfg else ""
        has_active_key = False
        has_revoked_key = False
        key_store_unavailable = False

        if key_store_path:
            try:
                from gateway.credentials.client_api_keys import client_api_key_store
                store = client_api_key_store(key_store_path)
                if store is None:
                    key_store_unavailable = True
                    logger.warning(
                        "client key store at %s is unavailable for client %s",
                        key_store_path, client,
                    )
                else:
                    client_keys = [
                        k for k in store.list_keys()
                        if k.name == client or client in getattr(k, "applications", ())
                    ]
                    if client_keys:
                        has_active_key = any(k.revoked_at is None for k in client_keys)
                        if not has_active_key:
                            has_revoked_key = True
            except Exception as exc:
                key_store_unavailable = True
                logger.warning(
                    "client key store at %s failed to load for client %s: %s",
                    key_store_path, client, exc,
                )

        # If client has keys in key store and ALL are revoked (and no static credential overrides)
        if has_revoked_key and not has_active_key and not has_static_credential:
            logger.info("client %s has revoked application keys and no static credential", client)
            return False

        # In authenticated mode: credential registration is strictly required
        if mode == "authenticated":
            if not has_static_credential:
                if key_store_unavailable:
                    # Key store status is required to establish eligibility, but key store is unreadable/unavailable -> fail closed
                    logger.warning(
                        "cannot establish credential eligibility for client %s: key store unavailable and no static credential",
                        client,
                    )
                    return False
                if not has_active_key:
                    logger.info(
                        "client %s has no active static credential or application key in authenticated mode",
                        client,
                    )
                    return False

        # 3. Authorization grants check
        if pr is not None and hasattr(pr, "_permission_sets") and pr._permission_sets:
            if client in pr._permission_sets:
                perms = pr._permission_sets[client]
                if not perms or len(perms) == 0:
                    logger.info("client %s has empty permission set", client)
                    return False
            elif mode == "authenticated":
                logger.info("client %s not in configured permission sets in authenticated mode", client)
                return False

        return True

    def _record_failure(
        self, job_id: str, *, base_backoff: float = 1.0, max_backoff: float = 60.0
    ) -> None:
        with self._lock:
            fails = self._failure_counts.get(job_id, 0) + 1
            self._failure_counts[job_id] = fails
            delay = min(max_backoff, base_backoff * (2 ** (fails - 1)))
            self._next_retry_at[job_id] = time.time() + delay

    def _record_success(self, job_id: str) -> None:
        with self._lock:
            self._failure_counts.pop(job_id, None)
            self._next_retry_at.pop(job_id, None)

    def stop(self, timeout: float = 2.0) -> None:
        """Stop the recovery loop and wait for active poll threads to terminate within deadline."""
        self._stop_event.set()
        with self._lock:
            loop_thread = self._loop_thread
            poll_threads = list(self._active_polls.values())
        deadline = time.monotonic() + max(0.0, float(timeout))
        if loop_thread is not None and loop_thread.is_alive():
            rem = max(0.0, deadline - time.monotonic())
            loop_thread.join(timeout=rem)
        for t in poll_threads:
            if t.is_alive():
                rem = max(0.0, deadline - time.monotonic())
                if rem <= 0.0:
                    break
                t.join(timeout=rem)

    def start_recovery_loop(
        self,
        store: Any,
        generation: Any,
        *,
        policy: Dict[str, Any],
        executor_factory: Callable[..., Any],
        resolve_principal: Optional[Callable[[str], Any]] = None,
        scan_interval: float = 5.0,
    ) -> None:
        """Start or update the process-owned self-sustaining recovery loop."""
        with self._lock:
            self._loop_params = {
                "store": store,
                "generation": generation,
                "policy": policy,
                "executor_factory": executor_factory,
                "resolve_principal": resolve_principal,
                "scan_interval": scan_interval,
            }
            # Initial scan run
            self.resume_recovered_jobs(
                store,
                generation,
                policy=policy,
                executor_factory=executor_factory,
                resolve_principal=resolve_principal,
            )
            if self._loop_thread is not None and self._loop_thread.is_alive():
                return
            self._stop_event.clear()

            def _loop() -> None:
                while not self._stop_event.is_set():
                    params = self._loop_params
                    interval = float(params.get("scan_interval", 5.0))
                    if self._stop_event.wait(timeout=interval):
                        break
                    try:
                        self.resume_recovered_jobs(
                            params["store"],
                            params["generation"],
                            policy=params["policy"],
                            executor_factory=params["executor_factory"],
                            resolve_principal=params["resolve_principal"],
                        )
                    except Exception as exc:
                        logger.warning("supervisor recovery loop error: %s", exc)

            thread = threading.Thread(
                target=_loop, name="batch-supervisor-loop", daemon=True
            )
            self._loop_thread = thread
            thread.start()

    def resume_recovered_jobs(
        self,
        store: Any,
        generation: Any,
        *,
        policy: Dict[str, Any],
        executor_factory: Callable[..., Any],
        resolve_principal: Optional[Callable[[str], Any]] = None,
    ) -> int:
        """Enumerate QUEUED and RUNNING native jobs with remote ids and resume polling.

        Paginated across all matching jobs (never stopping at 100).
        Enforces a concurrency ceiling on active polling threads.
        Applies exponential backoff on retryable failures.
        Re-validates permissions under current authenticated security policy.
        Never resubmits: only polls existing remote ids.
        """
        if store is None or generation is None:
            return 0

        resumed_count = 0
        max_concurrent = int(policy.get("supervisor_max_concurrent_polls", 10) or 10)
        base_backoff = float(policy.get("supervisor_base_backoff", 1.0))
        max_backoff = float(policy.get("supervisor_max_backoff", 60.0))

        if hasattr(store, "list_resumable_native_jobs"):
            try:
                candidate_jobs = store.list_resumable_native_jobs()
            except Exception as exc:
                logger.warning("failed to list resumable native jobs: %s", exc)
                candidate_jobs = []
        else:
            candidate_jobs = []
            for target_state in (BatchJobState.QUEUED, BatchJobState.RUNNING):
                offset = 0
                while True:
                    try:
                        batch = store.list_jobs(state=target_state, limit=100, offset=offset)
                    except Exception as exc:
                        logger.warning(
                            "failed to list jobs in state %s for supervisor recovery: %s",
                            target_state.value, exc,
                        )
                        break
                    if not batch:
                        break
                    candidate_jobs.extend(batch)
                    if len(batch) < 100:
                        break
                    offset += len(batch)

        now = time.time()
        for job in candidate_jobs:
            if not isinstance(job, BatchJobRecord):
                continue
            if job.mode != BatchExecutionMode.NATIVE:
                continue
            if not job.upstream_batch_id:
                continue

            with self._lock:
                self._prune_dead_polls_locked()
                if len(self._active_polls) >= max_concurrent:
                    break
                if self.is_polling(job.job_id) or job.job_id in self._launching:
                    continue
                next_at = self._next_retry_at.get(job.job_id, 0.0)
                if now < next_at:
                    continue
                self._launching.add(job.job_id)

            try:
                # Re-validate client eligibility and permissions under current policy.
                # No cooperative identity fallback is permitted for authenticated jobs.
                if not self._is_client_eligible(job.client, generation, policy):
                    logger.warning(
                        "cannot resume native job %s: client %s is not eligible or revoked under current policy",
                        job.job_id, job.client,
                    )
                    self._record_failure(job.job_id, base_backoff=base_backoff, max_backoff=max_backoff)
                    continue

                principal = None
                if resolve_principal is not None:
                    try:
                        principal = resolve_principal(job.client)
                    except Exception:
                        principal = None
                if principal is None:
                    pr = getattr(generation, "principal_resolver", None)
                    if pr is not None and hasattr(pr, "resolve_authenticated"):
                        try:
                            principal = pr.resolve_authenticated(
                                job.client,
                                credential_id=f"recovery:{job.client}",
                            )
                        except Exception:
                            principal = None

                if principal is None and getattr(generation, "principal_resolver", None) is not None:
                    logger.warning(
                        "cannot resume native job %s: unable to resolve authenticated principal for client %s",
                        job.job_id, job.client,
                    )
                    self._record_failure(job.job_id, base_backoff=base_backoff, max_backoff=max_backoff)
                    continue

                try:
                    executor = executor_factory(
                        provider=job.provider,
                        principal=principal,
                        environment=job.environment,
                        generation=generation,
                        policy=policy,
                    )
                except Exception as exc:
                    logger.warning(
                        "failed to build executor for recovered job %s: %s",
                        job.job_id, exc,
                    )
                    executor = None

                if executor is None:
                    logger.info(
                        "cannot resume native job %s: executor not available for provider %s",
                        job.job_id, job.provider,
                    )
                    self._record_failure(job.job_id, base_backoff=base_backoff, max_backoff=max_backoff)
                    continue

                # Verify authorization and enablement against current policy
                try:
                    executor.validate_enablement(job)
                except Exception as exc:
                    logger.warning(
                        "cannot resume native job %s: authorization/enablement denied: %s",
                        job.job_id, exc,
                    )
                    self._record_failure(job.job_id, base_backoff=base_backoff, max_backoff=max_backoff)
                    continue

                def _poll_worker(jid=job.job_id, exec_inst=executor):
                    try:
                        record = exec_inst.poll_until_terminal(jid)
                        if record is not None and record.state in (
                            BatchJobState.COMPLETED,
                            BatchJobState.FAILED,
                            BatchJobState.CANCELLED,
                            BatchJobState.UNCERTAIN,
                        ):
                            self._record_success(jid)
                        else:
                            self._record_failure(jid, base_backoff=base_backoff, max_backoff=max_backoff)
                    except Exception as exc:
                        logger.warning("resumed poll failed for job %s: %s", jid, exc)
                        self._record_failure(jid, base_backoff=base_backoff, max_backoff=max_backoff)
                    finally:
                        with self._lock:
                            self._active_polls.pop(jid, None)

                thread = threading.Thread(
                    target=_poll_worker,
                    name=f"batch-resume-{job.job_id[:12]}",
                    daemon=True,
                )
                with self._lock:
                    self._active_polls[job.job_id] = thread
                thread.start()
                resumed_count += 1
            finally:
                with self._lock:
                    self._launching.discard(job.job_id)

        return resumed_count


__all__ = ["NativeBatchSupervisor"]
