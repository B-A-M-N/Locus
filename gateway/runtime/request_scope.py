"""F07: the typed per-request identity scope (incremental facade migration).

The GatewayHandler facade used to carry request identity as individual
mutable attributes (``self.active_route``, ...) and thread it into the
HTTP executor as ten loose keyword parameters. ``RequestScope`` bundles
the identity the executor needs --
method, body, route model, secrets handle, log entry, request id, client
identity, and size estimates -- into ONE immutable object constructed
once at the facade boundary and never mutated afterwards.

This is the incremental first step of the audit's RequestScope
migration: only the ``execute_coordinator_request`` boundary moves.
Increment 2 removed the remaining request-IDENTITY facade attributes
(``_gateway_request_id`` now travels explicitly through the response
header helper; the write-only ``_executable_target`` was deleted);
``active_route``/``route_error``/``guard_bridge`` remain per-request
facade state with their own cross-helper readers, kept clean per
keep-alive request by the reset contract.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RequestScope:
    """The immutable per-request identity passed to the HTTP executor."""

    method: str
    body: bytes
    route_model: str
    route_model_resolved: str
    downstream_secrets: Any
    log_entry: Any
    request_id: str
    client: str
    est_tokens: int
    size_bucket: str


__all__ = ["RequestScope"]
