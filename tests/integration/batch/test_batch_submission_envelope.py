"""Client and operator batch submissions share one JSON envelope parser."""

import pytest

from gateway.batch.submission_envelope import (
    BatchSubmissionEnvelopeError,
    decode_batch_submission_body,
)


def test_batch_submission_envelope_decodes_utf8_object():
    assert decode_batch_submission_body(
        b'{"provider":"opencode_go","requests":[]}') == {
            "provider": "opencode_go", "requests": []}


@pytest.mark.parametrize("body", [b"{", b"\xff"])
def test_batch_submission_envelope_rejects_invalid_json_or_utf8(body):
    with pytest.raises(BatchSubmissionEnvelopeError,
                       match="body must be valid JSON"):
        decode_batch_submission_body(body)


@pytest.mark.parametrize("body", [b"null", b"[]", b'"value"', b"42"])
def test_batch_submission_envelope_requires_top_level_object(body):
    with pytest.raises(BatchSubmissionEnvelopeError,
                       match="body must be a JSON object"):
        decode_batch_submission_body(body)
