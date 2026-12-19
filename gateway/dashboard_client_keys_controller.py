"""Dashboard HTTP proxy orchestration for application-key routes."""
from __future__ import annotations

import json
from typing import Callable


class DashboardClientKeysController:
    """Validate and proxy client-key operations after dashboard auth checks."""

    def __init__(self, *, proxy: Callable, audit: Callable,
                 actor: str, last_use: Callable | None = None) -> None:
        self.proxy = proxy
        self.audit = audit
        self.actor = actor
        self.last_use = last_use

    def get(self):
        status, body = self.proxy("GET", "/__locus_gateway_client_keys")
        if status in (200, 503):
            try:
                payload = json.loads(body)
                payload["schema_version"] = 1
                keys = payload.get("keys")
                if isinstance(keys, list) and status == 200:
                    from gateway.credentials.client_key_rotation_projection import (
                        project_rotation_state,
                    )
                    rotations = project_rotation_state(keys)
                    for key in keys:
                        if isinstance(key, dict):
                            key["rotation"] = rotations.get(
                                key.get("key_id"), {
                                    "state": "rotation state unknown",
                                    "cli_state": "unknown",
                                    "actions": {},
                                })
                if (self.last_use is not None and isinstance(keys, list)
                        and status == 200):
                    try:
                        usage = self.last_use(keys)
                    except Exception:
                        usage = {}
                    for key in keys:
                        if not isinstance(key, dict):
                            continue
                        key_id = key.get("key_id")
                        evidence = (usage.get(key_id)
                                    if isinstance(usage, dict)
                                    and isinstance(key_id, str) else None)
                        key["last_successful_use"] = (
                            evidence if isinstance(evidence, dict)
                            else {"state": "unknown", "timestamp": None})
                body = json.dumps(payload, separators=(",", ":")).encode()
            except (TypeError, ValueError):
                pass
        return status, body

    def post(self, path: str, data: dict):
        if not path.startswith("/api/client-keys/"):
            return None
        action = path.rsplit("/", 1)[-1].replace("-", "_")
        if action in ("create", "preview", "plan"):
            if (set(data) - {"name", "principal_id", "environments", "applications", "models",
                             "providers", "accounts", "allow_multiple"}
                    or not isinstance(data.get("name"), str)
                    or ("principal_id" in data
                        and (not isinstance(data["principal_id"], str)
                             or not data["principal_id"]
                             or len(data["principal_id"]) > 64))
                    or ("environments" in data
                        and (not isinstance(data["environments"], list)
                             or any(not isinstance(value, str)
                                    for value in data["environments"])))
                    or ("applications" in data
                        and (not isinstance(data["applications"], list)
                             or not data["applications"]
                             or any(not isinstance(value, str)
                                    for value in data["applications"])))
                    or any(key in data and (
                        not isinstance(data[key], list)
                        or any(not isinstance(value, str)
                               for value in data[key]))
                           for key in ("models", "providers", "accounts"))
                    or ("allow_multiple" in data
                        and not isinstance(data["allow_multiple"], bool))):
                raise ValueError("invalid application key request")
        elif action in ("rotate", "stage_rotate", "revoke"):
            if (set(data) - {"name", "key_id", "staged", "models", "providers",
                             "accounts"}
                    or not isinstance(data.get("name"), str)):
                raise ValueError("invalid application key request")
        elif action == "retire_rotation":
            if (set(data) != {"name", "key_id", "successor_secret"}
                    or not isinstance(data.get("name"), str)
                    or not isinstance(data.get("key_id"), str)
                    or not isinstance(data.get("successor_secret"), str)
                    or len(data["successor_secret"]) > 128):
                raise ValueError("invalid application key request")
        else:
            raise ValueError("invalid application key action")

        target_action = ("preview_create" if action == "preview" else
                         "plan_create" if action == "plan" else action)
        target = "/__locus_gateway_client_keys/" + target_action
        status, body = self.proxy(
            "POST", target,
            json.dumps(data, separators=(",", ":")).encode())
        self.audit(
            "client_api_key_" + action, actor=self.actor,
            outcome="success" if status < 400 else "failure",
            target=str(data.get("name", ""))[:64])
        return status, body
