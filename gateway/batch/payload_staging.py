"""Validation and policy for durable staged batch request payloads.

The caller supplies the canonical SQLite connection and owns its transaction.
This module owns staging validation and the job/client/state/manifest policy.
"""
from __future__ import annotations

import hashlib
import json
import math
import time
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, List, Optional, Sequence

from gateway.batch.job import BatchJobState


class BatchStagingError(ValueError):
    """Staging failed before a durable payload was created."""


class PayloadStagingTooLarge(BatchStagingError):
    """A staged payload would exceed the job's total byte cap."""


def validate_ttl(ttl_seconds: Any) -> float:
    """Accept finite positive numeric TTL values, excluding bool and str."""
    if isinstance(ttl_seconds, bool) or not isinstance(
            ttl_seconds, (int, float, Decimal)):
        raise ValueError(f"staging TTL must be a number, got {ttl_seconds!r}")
    ttl = float(ttl_seconds)
    if not math.isfinite(ttl) or ttl <= 0:
        raise ValueError(f"staging TTL must be finite and > 0, got {ttl_seconds!r}")
    return ttl


def validate_cap(max_total_bytes: Any) -> int:
    """Accept a positive integer byte cap, excluding bool and coercions."""
    if isinstance(max_total_bytes, bool) or not isinstance(max_total_bytes, int):
        raise ValueError(f"max_total_bytes must be an int, got {max_total_bytes!r}")
    if max_total_bytes <= 0:
        raise ValueError(f"max_total_bytes must be > 0, got {max_total_bytes!r}")
    return max_total_bytes


def validate_now(now: Optional[float]) -> float:
    now_ts = time.time() if now is None else float(now)
    if not math.isfinite(now_ts):
        raise ValueError(f"staging timestamp must be finite, got {now!r}")
    return now_ts


def fingerprint_of(item: Any) -> str:
    if isinstance(item, Mapping):
        body = json.dumps(dict(item), separators=(",", ":"), sort_keys=True)
    else:
        body = json.dumps(item, separators=(",", ":"), sort_keys=True, default=str)
    return hashlib.sha256(body.encode("utf-8")).hexdigest()[:32]


def manifest_fingerprint(requests: Sequence[Any]) -> str:
    body = json.dumps(
        [fingerprint_of(r) if isinstance(r, Mapping) else r for r in requests],
        separators=(",", ":"), sort_keys=True, default=str)
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def descriptor_fingerprints(descriptors: Sequence[Any]) -> List[str]:
    out: List[str] = []
    for descriptor in descriptors or []:
        if (isinstance(descriptor, Mapping)
                and isinstance(descriptor.get("fingerprint"), str)):
            out.append(str(descriptor["fingerprint"]))
        else:
            out.append("")
    return out


def request_fingerprints(requests: Sequence[Any]) -> List[str]:
    return [fingerprint_of(request) for request in requests]


@dataclass(frozen=True)
class PreparedPayload:
    requests: list[Any]
    payload_json: str
    size_bytes: int
    now: float
    ttl: float


def prepare_payload(*, job_id: str, client: str, requests: Sequence[Any],
                    max_total_bytes: int, ttl_seconds: float,
                    ttl: Optional[float], now: Optional[float],
                    serialize: Callable[[Any], str]) -> PreparedPayload:
    """Validate caller inputs and size before the store opens a transaction."""
    resolved_ttl = ttl if ttl is not None else ttl_seconds
    ttl_val = validate_ttl(resolved_ttl)
    now_ts = validate_now(now)
    if not job_id or not client or not str(client).strip():
        raise BatchStagingError("staging requires a job_id and owning client")
    cap = validate_cap(max_total_bytes)
    staged_list = list(requests)
    payload = serialize(staged_list)
    size = len(payload.encode("utf-8"))
    if size > cap:
        raise PayloadStagingTooLarge(
            f"staged payload is {size} bytes; total cap is {cap}")
    return PreparedPayload(staged_list, payload, size, now_ts, ttl_val)


def stage_payload_in_transaction(*, conn: Any, payloads: Any, job_id: str,
                                 client: str, prepared: PreparedPayload,
                                 deserialize: Callable[[Optional[str]], Any]) -> None:
    """Enforce persisted job ownership/state/manifest then insert the payload.

    ``conn`` is the store's already locked, immediate transaction. Errors are
    raised to the store, which rolls the entire transaction back.
    """
    row = payloads.read_staging_job(conn, job_id)
    if row is None:
        raise BatchStagingError(f"cannot stage payload: no such job {job_id!r}")
    if str(row["client"]) != str(client):
        raise BatchStagingError(
            f"cannot stage payload for job {job_id!r}: client mismatch")
    if str(row["state"]) != BatchJobState.PENDING.value:
        raise BatchStagingError(
            f"cannot stage payload for job {job_id!r}: "
            f"state is {row['state']!r}, only PENDING may be staged")
    descriptors = deserialize(row["requests_json"]) or []
    descriptor_fps = descriptor_fingerprints(descriptors)
    if not descriptor_fps or any(not fingerprint for fingerprint in descriptor_fps):
        raise BatchStagingError(
            f"cannot stage payload for job {job_id!r}: "
            "job has no verified request manifest")
    if request_fingerprints(prepared.requests) != descriptor_fps:
        raise BatchStagingError(
            f"cannot stage payload for job {job_id!r}: "
            "request manifest does not match job descriptors")
    try:
        payloads.insert_staged_payload(
            conn, job_id, str(client), prepared.payload_json,
            prepared.size_bytes, prepared.now,
            prepared.now + prepared.ttl, replace=True)
    except Exception as exc:
        raise BatchStagingError(
            f"failed to stage payload for job {job_id!r}: {exc}") from exc
