"""Exact-replay and idempotency-conflict policy for batch submissions."""
from __future__ import annotations

import sqlite3
from typing import Any, Callable, Optional, Sequence

from gateway.batch.job import BatchJobRecord


class IdempotencyConflict(RuntimeError):
    """An idempotency key already names a different submission."""


def check_replay_conflict(
        conn: sqlite3.Connection, job: BatchJobRecord, *, payloads: Any,
        deserialize: Callable[[Optional[str]], Any],
        descriptor_fingerprints: Callable[[Sequence[Any]], list[str]],
        request_fingerprints: Callable[[Sequence[Any]], list[str]],
        staged_requests: Optional[Sequence[Any]] = None,
        staged_payload_json: Optional[str] = None) -> Optional[str]:
    """Return the matching job ID or raise when the key names other work.

    The caller owns the connection and transaction. This policy does not
    retrieve/commit jobs or handle uniqueness races; the Store does that.
    """
    if not job.idempotency_key:
        return None
    existing = conn.execute(
        "SELECT * FROM batch_jobs WHERE client=? AND idempotency_key=?",
        (job.client, job.idempotency_key)).fetchone()
    if existing is None:
        return None
    existing_id = str(existing["job_id"])
    differ = (
        str(existing["provider"]) != str(job.provider)
        or str(existing["account"]) != str(job.account)
        or str(existing["mode"]) != str(job.mode.value))
    if not differ:
        existing_descriptors = deserialize(existing["requests_json"]) or []
        if (descriptor_fingerprints(existing_descriptors)
                != descriptor_fingerprints(job.requests)):
            differ = True
    if not differ and staged_requests is not None:
        payload_row = payloads.read_fingerprint_body(conn, existing_id)
        if payload_row is not None:
            stored = deserialize(payload_row["payload_json"])
            if isinstance(stored, list):
                if (request_fingerprints(stored)
                        != request_fingerprints(list(staged_requests))):
                    differ = True
            elif (staged_payload_json is not None
                    and payload_row["payload_json"] != staged_payload_json):
                differ = True
    if differ:
        raise IdempotencyConflict(
            f"idempotency key {job.idempotency_key!r} for client "
            f"{job.client!r} already belongs to a different submission "
            f"(provider/account/mode/request manifest)")
    return existing_id
