"""Bounded, capability-gated microbatch scheduler (LOC-R28-02/03, R30-030/031).

Invariants:
- Opt-in (disabled by default) and strictly gated on
  ``backend_supports_verified_microbatch(backend)``.
- In serving mode (``fail_closed_serving=True``), refuses construction unless
  authoritative admission (``acquire_permit`` / ``release_permit``) and
  settlement (``on_settle``) bindings are supplied.
- Bounded pending groups, bounded settled-ID history (deque), duplicate active
  ``logical_request_id`` rejection, and explicit ``AggregateItemOutcome``
  preserving ``UNCERTAIN`` on ambiguous aggregate dispatch errors.
"""
from __future__ import annotations

from collections import deque
from concurrent.futures import Future
from dataclasses import dataclass, field
from enum import Enum
import threading
import time
from typing import Any, Callable, Mapping

from gateway.batch.microbatch_adapter import (
    MicrobatchItem,
    MicrobatchItemResult,
)
from gateway.batch.microbatch_policy import (
    MicrobatchCompatibilityKey,
    MicrobatchPolicy,
    backend_supports_verified_microbatch,
)


class AggregateItemOutcome(str, Enum):
    """Explicit per-item outcome preserving uncertainty across aggregate dispatch (R30-030)."""

    NOT_SENT = "not_sent"
    COMPLETED = "completed"
    FAILED_CONFIRMED = "failed_confirmed"
    CANCELLED_CONFIRMED = "cancelled_confirmed"
    UNCERTAIN = "uncertain"


@dataclass
class _PendingGroup:
    key: MicrobatchCompatibilityKey
    items: list[MicrobatchItem] = field(default_factory=list)
    futures: dict[str, Future] = field(default_factory=dict)
    total_tokens: int = 0
    total_bytes: int = 0
    earliest_deadline: float = float("inf")
    timer: threading.Timer | None = None


class MicrobatchScheduler:
    """Groups compatible requests briefly for verified multi-request backends."""

    def __init__(
        self,
        *,
        policy: MicrobatchPolicy,
        backend: Any,
        acquire_permit: Callable[[MicrobatchItem], Any] | None = None,
        release_permit: Callable[[Any], None] | None = None,
        on_settle: Callable[[MicrobatchItem, MicrobatchItemResult], None] | None = None,
        fail_closed_serving: bool = False,
        max_pending_groups: int = 128,
        max_settled_history: int = 4096,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if fail_closed_serving and (
            acquire_permit is None or release_permit is None or on_settle is None
        ):
            raise ValueError(
                "serving-mode MicrobatchScheduler requires authoritative "
                "acquire_permit, release_permit, and on_settle bindings"
            )
        self.policy = policy
        self.backend = backend
        self._acquire_permit = acquire_permit
        self._release_permit = release_permit
        self._on_settle = on_settle
        self._fail_closed_serving = bool(fail_closed_serving)
        self._max_pending_groups = max(1, int(max_pending_groups))
        self._clock = clock
        self._lock = threading.Lock()
        self._groups: dict[MicrobatchCompatibilityKey, _PendingGroup] = {}
        self._item_to_key: dict[str, MicrobatchCompatibilityKey] = {}
        self._settled_order: deque[str] = deque(maxlen=max(64, int(max_settled_history)))
        self._settled_ids: set[str] = set()
        self.settlement_errors: int = 0

    @property
    def active(self) -> bool:
        return bool(self.policy.enabled and backend_supports_verified_microbatch(self.backend))

    def submit(
        self,
        key: MicrobatchCompatibilityKey,
        item: MicrobatchItem,
    ) -> Future:
        """Submit one logical request; returns a Future resolving to MicrobatchItemResult."""
        fut: Future = Future()
        if item.is_cancelled:
            res = MicrobatchItemResult(
                logical_request_id=item.logical_request_id,
                status=499,
                body=b"",
                cancelled=True,
                error=AggregateItemOutcome.CANCELLED_CONFIRMED.value,
            )
            self._settle_once(item, res, fut)
            return fut

        if not self.active:
            self._dispatch_group([item], {item.logical_request_id: fut})
            return fut

        # R30-031: Reject duplicate active logical_request_id.
        to_flush: tuple[list[MicrobatchItem], dict[str, Future]] | None = None
        second_flush: tuple[list[MicrobatchItem], dict[str, Future]] | None = None
        with self._lock:
            if item.logical_request_id in self._item_to_key:
                res = MicrobatchItemResult(
                    logical_request_id=item.logical_request_id,
                    status=409,
                    body=b"",
                    error="duplicate_logical_request_id",
                )
                fut.set_result(res)
                return fut

            item_bytes = len(item.payload_bytes)
            item_tokens = max(0, int(item.estimated_input_tokens))

            # Bypass aggregation if single item already exceeds group limits or group cap reached.
            if (
                item_tokens > self.policy.max_total_input_tokens
                or item_bytes > self.policy.max_total_payload_bytes
                or (key not in self._groups and len(self._groups) >= self._max_pending_groups)
            ):
                bypass = True
            else:
                bypass = False

            if not bypass:
                group = self._groups.get(key)
                if group is not None and (
                    len(group.items) + 1 > self.policy.max_items
                    or group.total_tokens + item_tokens > self.policy.max_total_input_tokens
                    or group.total_bytes + item_bytes > self.policy.max_total_payload_bytes
                ):
                    to_flush = self._pop_group_locked(key)
                    group = None

                if group is None:
                    group = _PendingGroup(key=key)
                    self._groups[key] = group

                group.items.append(item)
                group.futures[item.logical_request_id] = fut
                group.total_tokens += item_tokens
                group.total_bytes += item_bytes
                group.earliest_deadline = min(group.earliest_deadline, item.deadline_monotonic)
                self._item_to_key[item.logical_request_id] = key

                now = self._clock()
                wait_s = min(
                    self.policy.max_wait_ms / 1000.0,
                    max(0.0, group.earliest_deadline - now),
                )
                should_flush_now = (
                    len(group.items) >= self.policy.max_items
                    or group.total_tokens >= self.policy.max_total_input_tokens
                    or group.total_bytes >= self.policy.max_total_payload_bytes
                    or wait_s <= 0.0
                )
                if should_flush_now:
                    second_flush = self._pop_group_locked(key)
                else:
                    if group.timer is None:
                        t = threading.Timer(wait_s, self.flush_key, args=(key,))
                        t.daemon = True
                        group.timer = t
                        t.start()

        if bypass:
            self._dispatch_group([item], {item.logical_request_id: fut})
            return fut
        if to_flush is not None:
            self._dispatch_group(*to_flush)
        if second_flush is not None:
            self._dispatch_group(*second_flush)
        return fut

    def cancel(self, logical_request_id: str) -> bool:
        """Cancel one logical request without cancelling unrelated items in its group."""
        cancelled_item: MicrobatchItem | None = None
        cancelled_fut: Future | None = None
        with self._lock:
            key = self._item_to_key.pop(logical_request_id, None)
            if key is None:
                return False
            group = self._groups.get(key)
            if group is None:
                return False
            for idx, it in enumerate(group.items):
                if it.logical_request_id == logical_request_id:
                    it.cancel_event.set()
                    cancelled_item = group.items.pop(idx)
                    cancelled_fut = group.futures.pop(logical_request_id, None)
                    group.total_tokens = max(0, group.total_tokens - max(0, int(it.estimated_input_tokens)))
                    group.total_bytes = max(0, group.total_bytes - len(it.payload_bytes))
                    break
            if not group.items:
                if group.timer is not None:
                    group.timer.cancel()
                self._groups.pop(key, None)

        if cancelled_item is not None and cancelled_fut is not None:
            res = MicrobatchItemResult(
                logical_request_id=logical_request_id,
                status=499,
                body=b"",
                cancelled=True,
                error=AggregateItemOutcome.CANCELLED_CONFIRMED.value,
            )
            self._settle_once(cancelled_item, res, cancelled_fut)
            return True
        return False

    def flush_key(self, key: MicrobatchCompatibilityKey) -> None:
        with self._lock:
            popped = self._pop_group_locked(key)
        if popped is not None:
            self._dispatch_group(*popped)

    def flush_all(self) -> None:
        """Flush all pending groups cleanly (e.g., on generation retirement)."""
        with self._lock:
            keys = list(self._groups.keys())
            batches = [self._pop_group_locked(k) for k in keys]
        for popped in batches:
            if popped is not None:
                self._dispatch_group(*popped)

    def _pop_group_locked(
        self, key: MicrobatchCompatibilityKey
    ) -> tuple[list[MicrobatchItem], dict[str, Future]] | None:
        group = self._groups.pop(key, None)
        if group is None:
            return None
        if group.timer is not None:
            group.timer.cancel()
            group.timer = None
        for it in group.items:
            self._item_to_key.pop(it.logical_request_id, None)
        return group.items, group.futures

    def _settle_once(
        self,
        item: MicrobatchItem,
        result: MicrobatchItemResult,
        fut: Future,
    ) -> None:
        with self._lock:
            if item.logical_request_id in self._settled_ids:
                return
            if len(self._settled_order) == self._settled_order.maxlen:
                evicted = self._settled_order.popleft()
                self._settled_ids.discard(evicted)
            self._settled_order.append(item.logical_request_id)
            self._settled_ids.add(item.logical_request_id)
        if self._on_settle is not None:
            try:
                self._on_settle(item, result)
            except Exception:
                # Track settlement failures explicitly (R30-030) rather than hiding silently.
                with self._lock:
                    self.settlement_errors += 1
        if not fut.done():
            fut.set_result(result)

    def _dispatch_group(
        self,
        items: list[MicrobatchItem],
        futures: dict[str, Future],
    ) -> None:
        permits: list[tuple[MicrobatchItem, Any]] = []
        admitted_items: list[MicrobatchItem] = []
        now = self._clock()

        for item in items:
            if item.is_cancelled:
                res = MicrobatchItemResult(
                    logical_request_id=item.logical_request_id,
                    status=499,
                    body=b"",
                    cancelled=True,
                    error=AggregateItemOutcome.CANCELLED_CONFIRMED.value,
                )
                self._settle_once(item, res, futures[item.logical_request_id])
                continue
            if item.deadline_monotonic <= now:
                res = MicrobatchItemResult(
                    logical_request_id=item.logical_request_id,
                    status=504,
                    body=b"",
                    error=AggregateItemOutcome.NOT_SENT.value,
                )
                self._settle_once(item, res, futures[item.logical_request_id])
                continue
            if self._acquire_permit is not None:
                permit = self._acquire_permit(item)
                if permit is None:
                    res = MicrobatchItemResult(
                        logical_request_id=item.logical_request_id,
                        status=429,
                        body=b"",
                        error=AggregateItemOutcome.NOT_SENT.value,
                    )
                    self._settle_once(item, res, futures[item.logical_request_id])
                    continue
                permits.append((item, permit))
            admitted_items.append(item)

        if not admitted_items:
            return

        ambiguous_error = False
        try:
            if backend_supports_verified_microbatch(self.backend):
                results: Mapping[str, MicrobatchItemResult] = self.backend.execute_aggregate(admitted_items)
            else:
                results = {}
                for it in admitted_items:
                    results[it.logical_request_id] = self.backend.execute_single(it)
        except Exception as exc:
            ambiguous_error = True
            for it in admitted_items:
                res = MicrobatchItemResult(
                    logical_request_id=it.logical_request_id,
                    status=502,
                    body=b"",
                    error=f"{AggregateItemOutcome.UNCERTAIN.value}:{type(exc).__name__}",
                )
                self._settle_once(it, res, futures[it.logical_request_id])
            return
        finally:
            if self._release_permit is not None:
                for _it, permit in permits:
                    try:
                        self._release_permit(permit)
                    except Exception:
                        pass

        for it in admitted_items:
            res = results.get(it.logical_request_id)
            if res is None:
                res = MicrobatchItemResult(
                    logical_request_id=it.logical_request_id,
                    status=502,
                    body=b"",
                    error=f"{AggregateItemOutcome.UNCERTAIN.value}:missing_aggregate_item_result",
                )
            self._settle_once(it, res, futures[it.logical_request_id])


__all__ = ["AggregateItemOutcome", "MicrobatchScheduler"]
