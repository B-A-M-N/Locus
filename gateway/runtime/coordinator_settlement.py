from __future__ import annotations

from typing import Any

from gateway.runtime.context import RequestResources
from gateway.runtime.coordinator_support import *  # shared protocol helpers
from gateway.runtime.coordinator_support import _attempt_category

class CoordinatorSettlementMixin:
    def settle_request(self, outcome: Any, resources: RequestResources) -> None:
        """Release every acquired resource exactly once."""
        try:
            resources.close()
        except Exception:
            pass


    def settle_delegation(self, holder: Any, resources: Any,
                          log_entry: Any) -> None:
        """Common cleanup for the delegated (coordinator-executed) path.

        Releases the currently held admission ticket (initial or
        re-admitted), closes the request scope (credential lease and any
        remaining registrations; the budget hold was already settled with
        typed semantics inside ``execute_logical_request``, and scope
        close only frees the idempotent hold -- never uncertain
        liability), then finalizes the request log exactly once
        (``_complete_request_log`` is idempotent, so the legacy loop's
        own finally stays safe on the fallback path, which never calls
        this). Every step runs: a ticket-release failure still closes
        resources and completes the log.
        """
        handler = self.handler
        cancelled = (
            getattr(log_entry, "cancellation_cause", "") ==
            "client_disconnected")
        try:
            if holder is not None:
                # Final settlement must NEVER re-acquire ingress for a
                # retry wait: with transition=False the durable ticket is
                # released (and the logical ticket closed) without touching
                # the worker pools.  Any still-held execution slot is
                # balanced exactly once by the terminal execution cleanup,
                # so settlement can never block on saturated ingress.
                #
                # The release carries the classified gateway outcome,
                # not a blanket success: a failed attempt settles as
                # failed, an uncertain execution stays uncertain (never
                # silently converted to success), and only an
                # unclassified request falls back to the cancelled flag.
                try:
                    holder.release(cancelled=cancelled, transition=False,
                                   outcome=authority_release_outcome(
                                       getattr(log_entry,
                                               "final_gateway_outcome",
                                               None),
                                       cancelled=cancelled))
                except Exception:
                    # Terminal path: nobody will retry this holder, and
                    # its ticket is the only handle on a still-charged
                    # shared reservation (local counters already rolled
                    # back by the failed release). Stash it on the
                    # controller -- a reachable owner holding no capacity
                    # accounting -- so the next admission drain or an
                    # explicit reconcile reclaims it exactly once
                    # instead of stranding it with the dropped holder.
                    # Best-effort and never masking: the original fault
                    # still propagates fail-closed.
                    try:
                        stash = getattr(
                            holder, "stash_stranded_shared", None)
                        if callable(stash):
                            stash()
                    except Exception:
                        pass
                    raise
                holder.close_logical()
        finally:
            try:
                if resources is not None:
                    resources.close()
            finally:
                complete = getattr(
                    handler, "_complete_request_log", None)
                if complete is not None:
                    complete(log_entry)
