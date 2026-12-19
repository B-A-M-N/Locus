"""Authenticated HTTP protocol for operator route-policy changes."""
from __future__ import annotations

import json
from typing import Callable

from gateway.runtime import http as runtime_http


def handle_route_policy(handler, *, unique_pairs: Callable):
    """Validate the HTTP request and delegate mutation to route-state owner."""
    if not handler._authorize_control_endpoint():
        handler._send_client_error(
            401, "gateway_authentication_required",
            "A valid status credential is required.")
        return
    try:
        raw = runtime_http.read_control_body(handler)
        payload = json.loads(raw, object_pairs_hook=unique_pairs)
        if (not isinstance(payload, dict)
                or set(payload) - {"action", "environment", "reason"}
                or payload.get("action") not in ("enable", "disable")
                or not isinstance(payload.get("environment"), str)
                or not payload["environment"]
                or len(payload["environment"]) > 96
                or ("reason" in payload
                    and (not isinstance(payload["reason"], str)
                         or len(payload["reason"]) > 256
                         or any(ord(ch) < 32 for ch in payload["reason"])) )):
            raise ValueError("action and environment are required")
        from gateway.credentials import route_state
        if payload["action"] == "disable":
            result = route_state.disable_route(
                payload["environment"],
                str(payload.get("reason", "dashboard operator action"))[:256])
        else:
            result = route_state.enable_route(payload["environment"])
    except runtime_http.ControlBodyError as exc:
        handler._send_client_error(exc.status, exc.code, str(exc))
        return
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        handler._send_client_error(400, "invalid_route_policy", str(exc))
        return
    except Exception:
        handler._send_client_error(
            400, "route_policy_rejected",
            "Route policy change was rejected.")
        return
    handler._send_control_json(200, result)
