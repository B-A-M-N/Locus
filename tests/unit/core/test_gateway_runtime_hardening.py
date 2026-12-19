"""R10 transport-side hardening proofs (leaf: gateway/transport.py only)."""
import io
import threading
import time

import pytest

from gateway.transport import (
    BufferedByteBudget,
    CommitViolationError,
    ControlBodyError,
    ResponseCommit,
    read_control_body,
)


def _deadline(seconds=5.0):
    return time.monotonic() + seconds


class _CountingStream(io.BytesIO):
    def __init__(self, data=b""):
        super().__init__(data)
        self.read_calls = 0

    def read(self, n=-1):
        self.read_calls += 1
        return super().read(n)


class _StallThenEOF(io.RawIOBase):
    """Readable fd that never yields data: select() always times out."""

    def readable(self):
        return True

    def read(self, n=-1):  # pragma: no cover - guarded by select first
        return b""


def test_invalid_length_400_without_consuming():
    for bad in ("garbage", "", "  ", "12abc", "3.5", "-0x1", None):
        headers = {} if bad is None else {"Content-Length": bad}
        stream = _CountingStream(b"SENSITIVE-BODY-BYTES")
        with pytest.raises(ControlBodyError) as ei:
            read_control_body(stream, headers, max_bytes=1024,
                              deadline=_deadline())
        assert ei.value.status == 400
        assert stream.read_calls == 0
        assert stream.getvalue() == b"SENSITIVE-BODY-BYTES"


def test_negative_length_400_without_consuming():
    stream = _CountingStream(b"xxxx")
    with pytest.raises(ControlBodyError) as ei:
        read_control_body(stream, {"Content-Length": "-5"}, max_bytes=1024,
                          deadline=_deadline())
    assert ei.value.status == 400
    assert stream.read_calls == 0


def test_missing_length_400_without_consuming():
    stream = _CountingStream(b"xxxx")
    with pytest.raises(ControlBodyError) as ei:
        read_control_body(stream, {}, max_bytes=1024, deadline=_deadline())
    assert ei.value.status == 400
    assert stream.read_calls == 0


def test_over_ceiling_413_before_reading():
    stream = _CountingStream(b"y" * 4096)
    with pytest.raises(ControlBodyError) as ei:
        read_control_body(stream, {"Content-Length": "4096"}, max_bytes=64,
                          deadline=_deadline())
    assert ei.value.status == 413
    assert stream.read_calls == 0


def test_success_returns_exact_bytes():
    body = b"a" * 100
    stream = _CountingStream(body + b"TRAILING")
    out = read_control_body(stream, {"content-length": "100"}, max_bytes=1024,
                            deadline=_deadline())
    assert out == body


def test_zero_length_returns_empty_without_read():
    stream = _CountingStream(b"leftover")
    out = read_control_body(stream, {"Content-Length": "0"}, max_bytes=1024,
                            deadline=_deadline())
    assert out == b""
    assert stream.read_calls == 0


def test_incomplete_body_400():
    stream = _CountingStream(b"short")
    with pytest.raises(ControlBodyError) as ei:
        read_control_body(stream, {"Content-Length": "100"}, max_bytes=1024,
                          deadline=_deadline())
    assert ei.value.status == 400


def test_stalled_upload_fails_within_deadline():
    raw = _StallThenEOF()
    start = time.monotonic()
    with pytest.raises(ControlBodyError) as ei:
        read_control_body(raw, {"Content-Length": "64"}, max_bytes=1024,
                          deadline=time.monotonic() + 0.3)
    elapsed = time.monotonic() - start
    assert ei.value.status in (400, 408)
    assert elapsed < 2.0


def test_commit_tracker_pre_commit_allowed():
    commit = ResponseCommit()
    assert commit.committed is False
    commit.check_can_send_error()  # must not raise
    commit.commit_bytes(0)
    assert commit.committed is False
    commit.check_can_send_error()


def test_commit_tracker_headers_forbid_post_commit_error():
    commit = ResponseCommit()
    commit.commit_headers()
    assert commit.committed is True
    with pytest.raises(CommitViolationError):
        commit.check_can_send_error()


def test_commit_tracker_bytes_forbid_post_commit_error():
    commit = ResponseCommit()
    commit.commit_bytes(128)
    assert commit.committed is True
    with pytest.raises(CommitViolationError):
        commit.check_can_send_error()


def test_budget_bounds_concurrent_holders_and_times_out():
    budget = BufferedByteBudget(100)
    first = budget.acquire(100, timeout=1.0)
    assert budget.used == 100
    assert budget.usage == 100
    with pytest.raises(TimeoutError):
        budget.acquire(1, timeout=0.2)
    assert budget.used == 100  # failed acquire held nothing
    first.release()
    assert budget.used == 0
    with budget.acquire(60, timeout=1.0):
        assert budget.used == 60
    assert budget.used == 0


def test_budget_release_idempotent():
    budget = BufferedByteBudget(10)
    token = budget.acquire(10, timeout=1.0)
    token.release()
    token.release()
    assert budget.used == 0


def test_budget_releases_on_exception():
    budget = BufferedByteBudget(50)
    with pytest.raises(RuntimeError):
        with budget.acquire(50, timeout=1.0):
            assert budget.used == 50
            raise RuntimeError("boom")
    assert budget.used == 0
    # Budget usable again after the exception path.
    with budget.acquire(50, timeout=1.0):
        pass
    assert budget.used == 0


def test_budget_second_holder_proceeds_after_release():
    budget = BufferedByteBudget(10)
    holder = budget.acquire(10, timeout=1.0)
    result = {}

    def _second():
        try:
            with budget.acquire(10, timeout=5.0):
                result["ok"] = True
        except Exception as exc:  # pragma: no cover
            result["error"] = exc

    thread = threading.Thread(target=_second)
    thread.start()
    time.sleep(0.2)
    assert "ok" not in result
    holder.release()
    thread.join(timeout=5.0)
    assert result.get("ok") is True
    assert budget.used == 0
