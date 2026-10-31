"""Pure process-boundary policies for the gateway entrypoint.

Extracted from gateway.runtime.entrypoint: receipt building and default
log-path selection. Stdlib only; no handler/config/admission imports.
"""

from __future__ import annotations

import os
from typing import Any, Dict, Optional


def _stop_receipt(already: bool, drained: bool,
                  grace_seconds: float) -> Dict[str, Any]:
    """Build the operator-stop reply from the drain outcome.

    ``shutdown_complete`` is true only when every admitted request
    drained within the bound; a partial drain reports
    ``incomplete_drain`` so the operator can distinguish it from a
    completed stop even if the control socket disappears. Never
    reports completed shutdown with outstanding workers.
    """
    grace = float(grace_seconds)
    if already:
        return {"stop_requested": True, "already": True,
                "grace_seconds": grace}
    return {"stop_requested": True, "already": False,
            "drained": bool(drained),
            "shutdown_complete": bool(drained),
            "incomplete_drain": not drained,
            "grace_seconds": grace}


def default_request_log_path(home: Optional[str] = None,
                             repo_root: Optional[str] = None) -> str:
    """Choose the Locus log path while retaining an existing FI log in place."""
    home = os.path.expanduser("~") if home is None else home
    repo_root = (
        os.path.dirname(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))))
        if repo_root is None else repo_root)
    legacy_candidates = (
        os.path.join(repo_root, "fi-gateway-log.jsonl"),
        os.path.join(home, ".fi-gateway", "gateway-requests.jsonl"),
    )
    for candidate in legacy_candidates:
        if os.path.exists(candidate):
            return candidate
    return os.path.join(
        home, ".local", "state", "locus", "gateway-requests.jsonl")


__all__ = ["_stop_receipt", "default_request_log_path"]
