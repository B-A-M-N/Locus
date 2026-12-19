"""Precommit stream classification and request-local gate state."""

from __future__ import annotations

from typing import Any

from gateway.runtime.http_precommit_gate import (
    PRECOMMIT_WINDOW_BYTES,
    PrecommitGate,
)


class PrecommitClassificationMixin:
    def classify_terminal_event(
        self,
        event: bytes,
        input_tokens: Any,
        held: bytes = b"",
        evidence: Any = "__unset__",
    ) -> Any:
        # Coordinator-path terminal classifier (P0-01/P0-03/P1-01/P2):
        # the shared runaway-guard bridge when present, else the legacy
        # inline fallback. Never raises. ``None`` means positively
        # LEGITIMATE genuine progress; a verdict with
        # ``classification_error`` means the classifier itself is
        # unavailable (fail-closed); ``no_progress`` means STUB or
        # INCOMPLETE; an explicit non-no-progress verdict with
        # ``suspect_reason`` records SUSPECTED evidence as telemetry
        # while staying legitimate. Use ``guard_outcome_of`` at
        # consumption sites. ``held`` carries the withheld window and
        # ``evidence`` the attempt's incremental observation, so a
        # warmup placeholder split across independent SSE events --
        # at any padding -- is still judged on its accumulated text.
        H = self.context.handler
        intent = self.context.intent
        state = self.context.state
        try:
            from gateway.streaming import (
                accumulated_output_text,
                classify_terminal_guard,
            )

            try:
                context = accumulated_output_text(bytes(held or b""))
            except Exception:
                context = ""
            if evidence == "__unset__":
                evidence = state.get("precommit_evidence")
            return classify_terminal_guard(
                event,
                endpoint=(intent or ""),
                config=(self.context.config
                        if self.context.config is not None
                        else getattr(H, "config", None)),
                input_tokens=input_tokens,
                bridge=getattr(H, "guard_bridge", None),
                context_text=context,
                evidence=evidence,
            )
        except Exception as exc:
            try:
                from gateway.streaming import TerminalGuardVerdict

                return TerminalGuardVerdict(
                    no_progress=True,
                    classification_error=True,
                    classification_error_reason=(
                        "http_gate: %s: %s" % (type(exc).__name__, exc)
                    ),
                    detector="http_gate",
                    guard_reason="classifier failure",
                )
            except Exception:
                return None

    def gate_input_tokens(
        self,
    ) -> Any:
        # Prompt size for the guard: the request body's own estimate.
        # (Response usage is not parsed yet mid-stream.)
        body = self.context.body
        try:
            from gateway.usage import estimate_tokens

            return int(estimate_tokens(bytes(body or b"")) or 0)
        except Exception:
            return 0

    def gate_endpoint(
        self,
    ) -> str:
        # Legacy endpoint family for terminal rules (mirrors the
        # execution intake mapping): adapter-family markers
        # ([DONE] / finish_reason / message_stop) only count on
        # their own families. The generic "completed" rule fires
        # on any endpoint.
        intent = self.context.intent
        if (intent or "") == "messages":
            return "/v1/messages"
        if (intent or "") in ("chat", "completion"):
            return "/v1/chat/completions"
        return ""

    def gate(
        self,
    ) -> Any:
        state = self.context.state
        gate = state.get("precommit_gate")
        if gate is None:
            try:
                gate = PrecommitGate(
                    window=int(state.get("precommit_window") or PRECOMMIT_WINDOW_BYTES),
                    generation=int(state.get("precommit_generation", 0) or 0),
                    grace_s=self.context.grace_seconds,
                    max_uncommitted_seconds=state.get(
                        "precommit_max_uncommitted_seconds"),
                )
            except Exception:
                return None
            state["precommit_gate"] = gate
        return gate

    def evidence(
        self,
    ) -> Any:
        state = self.context.state
        evidence = state.get("precommit_evidence")
        if evidence is None:
            try:
                from gateway.streaming import (
                    IncrementalStreamEvidence,
                )

                evidence = IncrementalStreamEvidence()
            except Exception:
                return None
            state["precommit_evidence"] = evidence
        return evidence
