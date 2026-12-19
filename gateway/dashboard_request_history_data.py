"""Bounded request-list query, cursor pagination, and summary projection."""
from __future__ import annotations

import base64
import json
import math
import time
from typing import Any, Callable, Dict, List, Mapping, Sequence, Tuple

_REQUESTS_RESPONSE_BUDGET = 56 * 1024


def _cursor_encode(completed: float, logical_id: str, start: float,
                   end: float, window: str) -> str:
    raw = json.dumps([float(completed), logical_id, float(start), float(end), window],
                     separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _cursor_decode(cursor: str, window: str,
                   windows: Mapping[str, int]) -> Tuple[float, str, float, float]:
    if not cursor or len(cursor) > 512:
        raise ValueError("invalid pagination cursor")
    try:
        parts = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        completed, logical_id, cursor_start, cursor_end, cursor_window = parts
        completed = float(completed)
        cursor_start, cursor_end = float(cursor_start), float(cursor_end)
        if (not isinstance(logical_id, str) or len(logical_id) > 128
                or cursor_window != window
                or not math.isfinite(cursor_start) or not math.isfinite(cursor_end)
                or cursor_end - cursor_start != windows[window]
                or cursor_end > time.time() + 60):
            raise ValueError
        return completed, logical_id, cursor_start, cursor_end
    except Exception as exc:
        raise ValueError("invalid pagination cursor") from exc


class DashboardRequestHistoryData:
    @staticmethod
    def page(index: Any, *, window: str, start: float, end: float,
             limit: Any, cursor: str,
             where_for: Callable[..., Tuple[str, Sequence[Any]]],
             windows: Mapping[str, int],
             summary_for: Callable[[str, float, Mapping[str, Any]], Dict[str, Any]],
             envelope_for: Callable[..., Dict[str, Any]]) -> Dict[str, Any]:
        """Build one bounded request page from the shared telemetry index."""
        try:
            page_size = int(limit)
        except (TypeError, ValueError):
            raise ValueError("limit must be an integer")
        if page_size < 1 or page_size > 100:
            raise ValueError("limit must be between 1 and 100")
        where, values = where_for(start, end)
        cursor_clause = ""
        cursor_values: List[Any] = []
        if cursor:
            stamp, logical_id, start, end = _cursor_decode(cursor, window, windows)
            where, values = where_for(start, end)
            cursor_clause = " AND (completed<? OR (completed=? AND logical_id<?))"
            cursor_values = [stamp, stamp, logical_id]
        total = int(index.query(
            "SELECT COUNT(*) AS n FROM requests WHERE " + where,
            values)[0]["n"])
        rows = index.query(
            "SELECT logical_id,completed,payload FROM requests WHERE " + where
            + cursor_clause
            + " ORDER BY completed DESC,logical_id DESC LIMIT ?",
            list(values) + cursor_values + [page_size + 1],
        )
        base = envelope_for(
            index, start, end, window=window,
            requests=[], total_in_window=total, next_cursor=None)
        summaries = []
        next_cursor = None
        for position, row in enumerate(rows[:page_size]):
            item = json.loads(row["payload"])
            summary = summary_for(row["logical_id"], row["completed"], item)
            summaries.append(summary)
            has_more = position < len(rows) - 1 or len(rows) > page_size
            candidate_cursor = (
                _cursor_encode(float(row["completed"]), str(row["logical_id"]),
                               start, end, window)
                if has_more else None)
            candidate = dict(base, requests=list(summaries),
                             next_cursor=candidate_cursor)
            encoded_size = len(json.dumps(
                candidate, separators=(",", ":"),
                ensure_ascii=True).encode("utf-8"))
            if encoded_size > _REQUESTS_RESPONSE_BUDGET:
                summaries.pop()
                if not summaries:
                    raise ValueError("request summary exceeds response size limit")
                last = rows[position - 1]
                next_cursor = _cursor_encode(
                    float(last["completed"]), str(last["logical_id"]),
                    start, end, window)
                break
            next_cursor = candidate_cursor
        result = dict(base, requests=summaries, next_cursor=next_cursor)
        if len(json.dumps(result, separators=(",", ":"),
                          ensure_ascii=True).encode("utf-8")) > _REQUESTS_RESPONSE_BUDGET:
            raise ValueError("request summary exceeds response size limit")
        return result
