#!/usr/bin/env python3
"""Compare legacy copying SSE framing with the shared cursor-based iterator.

Synthetic local benchmark only; it sends no network traffic and makes no
provider-latency claim.
"""
from __future__ import annotations

import json
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import gateway.streaming_sse as framing


def _legacy_iter(chunks, max_event_size=1024 * 1024):
    """Reference the pre-cursor loop for an apples-to-apples comparison."""
    pending = bytearray()
    for chunk in chunks:
        pending.extend(chunk)
        while True:
            found = framing._find_sse_boundary(bytes(pending))
            if found is None:
                if len(pending) > max_event_size:
                    raise framing.SSEFrameTooLarge()
                break
            boundary, separator_size = found
            end = boundary + separator_size
            if end > max_event_size:
                raise framing.SSEFrameTooLarge()
            event = bytes(pending[:end])
            del pending[:end]
            if event:
                yield event
    while pending:
        found = framing._find_sse_boundary(bytes(pending), eof=True)
        if found is None:
            break
        boundary, separator_size = found
        end = boundary + separator_size
        if end > max_event_size:
            raise framing.SSEFrameTooLarge()
        event = bytes(pending[:end])
        del pending[:end]
        if event:
            yield event


def _sample(parser, chunks):
    pending_copy_bytes = 0
    find = framing._find_sse_boundary

    def measured_find(buf, start=0, eof=False):
        nonlocal pending_copy_bytes
        if isinstance(buf, bytes):
            pending_copy_bytes += len(buf)
        return find(buf, start, eof=eof)

    framing._find_sse_boundary = measured_find
    started = time.process_time()
    try:
        events = sum(1 for _ in parser(chunks))
    finally:
        framing._find_sse_boundary = find
    return time.process_time() - started, events, pending_copy_bytes


def main() -> None:
    frame = (
        b'data: {"choices":[{"delta":{"content":"hello world"}}]}\n\n')
    wire = frame * 120_000 + b"data: [DONE]\n\n"
    chunks = [wire[i:i + 16_384] for i in range(0, len(wire), 16_384)]
    parsers = {
        "legacy": _legacy_iter,
        "cursor": framing._iter_sse_events,
    }
    samples = {name: [] for name in parsers}
    counts = {}
    copy_bytes = {}
    # Alternate order to reduce warm-up and background-load bias.
    for repeat in range(5):
        names = tuple(parsers) if repeat % 2 == 0 else tuple(reversed(parsers))
        for name in names:
            elapsed, count, copied = _sample(parsers[name], chunks)
            samples[name].append(elapsed)
            counts[name] = count
            copy_bytes[name] = copied
    mb = len(wire) / (1024 * 1024)
    print(json.dumps({
        "input_bytes": len(wire),
        "events": counts,
        "cpu_seconds_per_mib_median": {
            name: round(statistics.median(values) / mb, 4)
            for name, values in samples.items()
        },
        "pending_buffer_copy_bytes_per_mib": {
            name: round(value / mb, 1)
            for name, value in copy_bytes.items()
        },
        "samples_cpu_seconds": {
            name: [round(value, 4) for value in values]
            for name, values in samples.items()
        },
    }, sort_keys=True))


if __name__ == "__main__":
    main()
