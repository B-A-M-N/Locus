"""Dashboard HTTP orchestration for batch list, submit, detail, and cancel."""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Callable, Optional


_JSON_CONTENT_TYPE = "application/json; charset=utf-8"
_BATCH_SUBMIT_BODY_LIMIT = 16 * 1024 * 1024


@dataclass(frozen=True)
class DashboardBatchResponse:
    status: int
    body: bytes
    content_type: str = _JSON_CONTENT_TYPE


class DashboardBatchController:
    """Batch route adapter with all HTTP dependencies supplied explicitly."""

    def __init__(self, *, proxy: Callable, read_body: Callable,
                 same_origin: Callable[[], bool],
                 json_content_type: Callable[[], bool], actor: str,
                 audit: Callable, unique_json_object: Callable,
                 body_error_type: type[Exception], cancel_body_limit: int):
        self.proxy = proxy
        self.read_body = read_body
        self.same_origin = same_origin
        self.json_content_type = json_content_type
        self.actor = actor
        self.audit = audit
        self.unique_json_object = unique_json_object
        self.body_error_type = body_error_type
        self.cancel_body_limit = cancel_body_limit

    @staticmethod
    def _json(payload: Any) -> bytes:
        return json.dumps(payload).encode()

    @classmethod
    def _error(cls, status: int, code: str, message: str):
        return DashboardBatchResponse(status, cls._json({
            "error": {"code": code, "message": message, "status": status}}))

    def get(self, path: str, query: str = "") -> Optional[DashboardBatchResponse]:
        if path == "/api/batches":
            target = "/__locus_gateway_batches" + ("?" + query if query else "")
            status, body = self.proxy("GET", target)
            return DashboardBatchResponse(status, body)
        prefix = "/api/batches/"
        if path.startswith(prefix):
            job_id = path[len(prefix):].rstrip("/")
            if not job_id or "/" in job_id:
                return DashboardBatchResponse(
                    404, b"Not found", "text/plain; charset=utf-8")
            status, body = self.proxy(
                "GET", "/__locus_gateway_batches/" + job_id)
            return DashboardBatchResponse(status, body)
        return None

    def post(self, path: str) -> Optional[DashboardBatchResponse]:
        if path == "/api/batches":
            return self._submit()
        prefix = "/api/batches/"
        suffix = "/cancel"
        if path.startswith(prefix) and path.endswith(suffix):
            job_id = path[len(prefix):-len(suffix)]
            return self._cancel(job_id)
        return None

    def _check_mutation_request(self, operation: str):
        if not self.same_origin():
            return self._error(
                403, "same_origin_required",
                f"Batch {operation} requires a same-origin request.")
        if not self.json_content_type():
            return self._error(
                415, "application_json_required",
                f"Batch {operation} requires application/json.")
        return None

    def _read_json_object(self, *, max_bytes: int, operation: str):
        try:
            raw = self.read_body(max_bytes=max_bytes)
            data = (json.loads(raw, object_pairs_hook=self.unique_json_object)
                    if raw.strip() else {})
            if not isinstance(data, dict):
                raise ValueError(f"invalid batch {operation} request")
            return data, None
        except self.body_error_type as exc:
            return None, self._error(exc.status, exc.code, exc.message)
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            code = ("invalid_batch_submission" if operation == "submission"
                    else "invalid_batch_cancel")
            return None, self._error(400, code, str(exc))

    def _submit(self):
        error = self._check_mutation_request("submission")
        if error is not None:
            return error
        data, error = self._read_json_object(
            max_bytes=_BATCH_SUBMIT_BODY_LIMIT, operation="submission")
        if error is not None:
            return error
        body = json.dumps(data, separators=(",", ":")).encode()
        status, response = self.proxy(
            "POST", "/__locus_gateway_batches/submit", body)
        self.audit("batch_submit", actor=self.actor,
                   outcome="success" if status < 400 else "failure",
                   target=str(data.get("provider", ""))[:96])
        return DashboardBatchResponse(status, response)

    def _cancel(self, job_id: str):
        if not job_id or "/" in job_id:
            return DashboardBatchResponse(
                404, b"Not found", "text/plain; charset=utf-8")
        error = self._check_mutation_request("cancellation")
        if error is not None:
            return error
        data, error = self._read_json_object(
            max_bytes=self.cancel_body_limit, operation="cancel")
        if error is not None:
            return error
        if set(data) - {"reason"} or (
                "reason" in data and not isinstance(data["reason"], str)):
            return self._error(400, "invalid_batch_cancel",
                               "invalid batch cancel request")
        body = json.dumps(
            {"reason": str(data.get("reason", ""))[:256]},
            separators=(",", ":")).encode()
        status, response = self.proxy(
            "POST", "/__locus_gateway_batches/" + job_id + "/cancel", body)
        self.audit("batch_cancel", actor=self.actor,
                   outcome="success" if status < 400 else "failure",
                   target=job_id[:96])
        return DashboardBatchResponse(status, response)
