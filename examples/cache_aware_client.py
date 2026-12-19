#!/usr/bin/env python3
"""Runnable reference cooperative client exercising CooperativeContextSession (LOC-R30-008)."""
from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gateway.context.session import CooperativeContextSession
from gateway.router.cache_economics import CachePricingRates


def run_http_agent_loop(
    *,
    gateway_url: str,
    model: str,
    session_id: str = "agent-loop-1",
    principal_id: str = "demo-agent",
    workspace_id: str = "locus-repo",
    auth_token: str | None = None,
    file_contents: dict[str, str] | None = None,
    command_outputs: dict[str, tuple[int, str]] | None = None,
    max_steps: int = 6,
) -> dict:
    """Execute a real multi-turn tool-calling agent loop over HTTP through Locus (LOC-R31-007)."""
    session = CooperativeContextSession(
        session_id=session_id,
        principal_id=principal_id,
        workspace_id=workspace_id,
        system_prompt="You are a careful systems engineer. Use tools to inspect files and run tests.",
    )
    files = dict(file_contents or {})
    cmds = dict(command_outputs or {})
    session.append_user_turn("Inspect gateway/router/resolver.py, run pytest, and verify the failure.")

    dedup_reads = 0
    tool_calls_executed = 0
    artifact_refs: list[str] = []
    http_turns = 0
    final_answer = ""

    url = f"{gateway_url.rstrip('/')}/v1/chat/completions"
    for _ in range(max(1, int(max_steps))):
        req_body = session.build_request_payload(model=model)
        req_body["max_tokens"] = 256
        meta = session.metadata()
        headers = {
            "Content-Type": "application/json",
            "X-Locus-Session-Id": session.session_id,
            "X-Locus-Context-Generation": str(meta.context_generation),
            "X-Locus-Prefix-Event": meta.event_kind.value,
        }
        if auth_token:
            headers["Authorization"] = f"Bearer {auth_token}"
        req = urllib.request.Request(
            url,
            data=json.dumps(req_body).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        http_turns += 1
        msg = (data.get("choices") or [{}])[0].get("message") or {}
        tcalls = msg.get("tool_calls") or []
        if not tcalls:
            final_answer = str(msg.get("content", "") or "")
            session.append_assistant_turn(final_answer)
            break

        for tc in tcalls:
            fn = tc.get("function") or {}
            name = str(fn.get("name", ""))
            args = json.loads(fn.get("arguments", "{}") or "{}")
            tool_calls_executed += 1
            if name == "read_file":
                path = str(args.get("path", ""))
                content = files.get(path, "")
                _, was_dedup, ref = session.record_file_read(path, content)
                if was_dedup:
                    dedup_reads += 1
                if ref:
                    artifact_refs.append(ref)
            elif name == "run_command":
                cmd = str(args.get("command", ""))
                exit_code, out = cmds.get(cmd, (0, "ok"))
                comp = session.record_tool_result(cmd, out, exit_code=exit_code)
                if comp.artifact_reference:
                    artifact_refs.append(comp.artifact_reference)

    recovered_samples = [
        session.recover_artifact(ref, 1, 120) or ""
        for ref in artifact_refs
    ]
    return {
        "http_turns": http_turns,
        "tool_calls_executed": tool_calls_executed,
        "deduplicated_file_reads": dedup_reads,
        "compression_tokens_saved": session.total_compression_tokens_saved,
        "artifact_count": len(artifact_refs),
        "recovered_samples": recovered_samples,
        "final_answer": final_answer,
        "context_generation": session.context_generation,
    }


def run_reference_demo() -> dict:
    session = CooperativeContextSession(
        session_id="demo-agent-session-1",
        principal_id="demo-agent",
        workspace_id="locus-repo",
        system_prompt="You are a careful systems engineer. Follow all repository contracts.",
    )
    sample_file = "\n".join(f"def fn_{i}(x): return x + {i}" for i in range(120))
    build_log = "\n".join(
        [f"[build] compiling file_{i}.py" for i in range(60)]
        + ["ERROR: assertion failed in test_auth.py:42"]
        + [f"[build] compiling file_{i}.py" for i in range(61, 120)]
    )

    session.append_user_turn("Inspect resolver and run tests.")
    _, dedup1, ref_file = session.record_file_read("gateway/router/resolver.py", sample_file)
    comp = session.record_tool_result("pytest", build_log, exit_code=1)
    session.append_assistant_turn("Found failure in test_auth.py:42.")

    session.append_user_turn("Re-check resolver.py before patching.")
    _, dedup2, _ = session.record_file_read("gateway/router/resolver.py", sample_file)

    advice = session.evaluate_compaction(
        context_limit=128_000,
        expected_next_turn_growth=1500,
        expected_remaining_turns=10,
        expected_cache_survival=0.95,
        estimated_compacted_tokens=1000,
        rates=CachePricingRates(
            input_per_token=Decimal("0.00000015"),
            cache_read_per_token=Decimal("0.000000003"),
            output_per_token=Decimal("0.00000060"),
        ),
    )
    recovered = session.recover_artifact(comp.artifact_reference, 60, 62) or ""
    return {
        "turn_count": session.turn_number,
        "first_read_deduplicated": dedup1,
        "second_read_deduplicated": dedup2,
        "error_preserved_in_context": "ERROR: assertion failed" in comp.representation,
        "error_recovered_from_artifact": "ERROR: assertion failed" in recovered,
        "compression_tokens_saved": session.total_compression_tokens_saved,
        "compaction_action": advice.action.value,
        "context_generation": session.context_generation,
    }


if __name__ == "__main__":
    print(json.dumps(run_reference_demo(), indent=2))
