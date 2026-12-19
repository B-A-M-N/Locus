"""Content-free prefix diagnostics and semantic event boundaries."""
import json
from unittest import mock

from gateway.streaming import IncrementalStreamEvidence, scan_precommit_window
from gateway.runtime.http import PrecommitGate

DIVERSE_TEXT = " ".join("token" + chr(97 + i // 26) + chr(97 + i % 26) for i in range(80))


def frame(kind, delta):
    return b'data: ' + json.dumps({'type': kind, 'delta': delta}).encode() + b'\n\n'


def test_unknown_event_type_never_logs_arbitrary_content():
    evidence = IncrementalStreamEvidence()
    evidence.feed_held(frame('SECRET_RESPONSE_CONTENT', 'private output'))
    assert evidence.event_type_counts == {'unknown': 1}
    assert 'SECRET' not in json.dumps(evidence.event_type_counts)


def test_reasoning_only_is_not_assistant_output():
    raw = frame('response.reasoning_summary_text.delta',
                DIVERSE_TEXT)
    with mock.patch('gateway.streaming._RG', None):
        evidence = IncrementalStreamEvidence()
        evidence.feed_held(raw, endpoint='/v1/responses')
        assert not evidence.exonerated()
        assert not scan_precommit_window(raw, endpoint='/v1/responses')[1]


def test_responses_output_text_retains_positive_work_evidence():
    raw = frame('response.output_text.delta',
                DIVERSE_TEXT)
    evidence = IncrementalStreamEvidence()
    evidence.feed_held(raw, endpoint='/v1/responses')
    assert evidence.exonerated()
    assert evidence.event_type_counts == {'response.output_text.delta': 1}


def test_gate_transitions_are_bounded_and_content_free():
    gate = PrecommitGate()
    gate.append(b'PRIVATE_BODY')
    gate.mark_progress()
    assert gate.try_commit(0)
    gate.close()
    assert len(gate.transitions) <= 16
    assert 'PRIVATE_BODY' not in json.dumps(gate.transitions)
    assert gate.transitions[0]['policy'] == 'holding'
    assert gate.transitions[-1]['policy'] == 'committed'
    assert gate.closed
