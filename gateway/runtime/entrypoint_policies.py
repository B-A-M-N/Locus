"""Pure process-boundary policies for the gateway entrypoint.

Extracted from gateway.runtime.entrypoint: receipt building and default
log-path selection. Stdlib only; no handler/config/admission imports.
"""

from __future__ import annotations

import os
from typing import Any, Dict, Optional

from gateway.state_paths import locus_state_paths, state_dir_is_configured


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
    """Choose the operator state log; never infer the source from checkout files."""
    if state_dir_is_configured():
        return str(locus_state_paths(home=home).state_dir / "gateway-requests.jsonl")
    home = os.path.expanduser("~") if home is None else home
    locus_path = os.path.join(home, ".local", "state", "locus",
                              "gateway-requests.jsonl")
    if os.path.exists(locus_path):
        return locus_path
    legacy_path = os.path.join(home, ".fi-gateway", "gateway-requests.jsonl")
    if os.path.exists(legacy_path):
        return legacy_path
    return locus_path


__all__ = ["_stop_receipt", "default_request_log_path"]
