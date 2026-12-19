"""Bounded concurrent fan-out for gateway-managed batch requests.

This module owns only the worker window: initial fill, sliding refill, and
draining already-dispatched work. Callers retain job state, persistence, and
the policy for interpreting cancellation or uncertain outcomes.
"""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from typing import Callable, Generic, Optional, TypeVar


T = TypeVar("T")


@dataclass(frozen=True)
class DispatchWindowResult(Generic[T]):
    """Results from launched items and why the window stopped, if it did."""

    results: tuple[tuple[int, T], ...]
    next_index: int
    stop_reason: Optional[str] = None


def run_dispatch_window(
    *,
    total: int,
    max_workers: int,
    execute_item: Callable[[int], T],
    cancel_requested: Callable[[], bool],
    record_result: Callable[[T], None],
    is_uncertain: Callable[[T], bool],
) -> DispatchWindowResult[T]:
    """Run a bounded sliding window and durably report each completed item.

    `record_result` is supplied by the lifecycle owner and called as each
    future resolves, preserving partial-result durability if a later future
    raises. It must not own job-state transitions or window policy.
    """
    if total < 0:
        raise ValueError("total must be non-negative")
    workers = max(1, int(max_workers))
    completed: list[tuple[int, T]] = []
    next_index = 0
    stop_reason: Optional[str] = None

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {}

        def fill_window() -> None:
            nonlocal next_index, stop_reason
            while next_index < total and len(futures) < workers:
                if cancel_requested():
                    stop_reason = "cancelled"
                    return
                index = next_index
                futures[pool.submit(execute_item, index)] = index
                next_index += 1

        fill_window()
        while futures:
            done, _ = wait(futures, return_when=FIRST_COMPLETED)
            for future in done:
                index = futures.pop(future)
                item_result = future.result()
                completed.append((index, item_result))
                record_result(item_result)
                if stop_reason is None and is_uncertain(item_result):
                    stop_reason = "uncertain"

            if stop_reason is None and next_index < total:
                if cancel_requested():
                    stop_reason = "cancelled"
                else:
                    fill_window()

    completed.sort(key=lambda pair: pair[0])
    return DispatchWindowResult(
        results=tuple(completed), next_index=next_index,
        stop_reason=stop_reason,
    )
