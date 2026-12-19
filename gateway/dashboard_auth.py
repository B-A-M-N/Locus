"""Local dashboard administrator credentials and server-side sessions.

The dashboard's gateway status credential authenticates dashboard-to-gateway
control calls. This module owns a separate human administrator password and
the dashboard browser session lifecycle.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import secrets
import threading
import time
from typing import Any, Deque, Dict, Optional, Tuple
from http.cookies import SimpleCookie

# The administrator account has one owner: gateway/control/
# admin_accounts.py. This module keeps the browser session lifecycle and
# re-exports the account surface the dashboard already imports.
from gateway.control.admin_accounts import (  # noqa: F401
    AdminAccountStore,
    default_admin_path,
    validate_password,
    validate_username,
)

_SESSION_ABSOLUTE_SECONDS = 8 * 60 * 60
_SESSION_IDLE_SECONDS = 30 * 60
_SESSION_LIMIT = 256
_LOGIN_WINDOW_SECONDS = 300
_LOGIN_LOCK_SECONDS = 60
_LOGIN_FAILURE_LIMIT = 5
_LOGIN_KEY_LIMIT = 1024


class SessionStore:
    """Bounded server-side dashboard sessions indexed by token digest."""

    def __init__(self, *, clock=time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._sessions: Dict[str, Tuple[float, float, str, str]] = {}

    @staticmethod
    def _digest(token: str) -> str:
        return hashlib.sha256(token.encode("ascii", "ignore")).hexdigest()

    def create(self, revision: str, actor: str = "") -> str:
        token = secrets.token_urlsafe(32)
        now = self._clock()
        with self._lock:
            self._expire(now)
            if len(self._sessions) >= _SESSION_LIMIT:
                oldest = min(self._sessions, key=lambda key: self._sessions[key][1])
                self._sessions.pop(oldest, None)
            self._sessions[self._digest(token)] = (
                now, now, revision, str(actor)[:64])
        return token

    def validate(self, token: str, revision: str) -> bool:
        if not isinstance(token, str) or not 40 <= len(token) <= 128:
            return False
        now = self._clock()
        digest = self._digest(token)
        with self._lock:
            self._expire(now)
            record = self._sessions.get(digest)
            if record is None or not revision or record[2] != revision:
                self._sessions.pop(digest, None)
                return False
            created, _last_seen, _revision, actor = record
            self._sessions[digest] = (created, now, revision, actor)
            return True

    def actor(self, token: str, revision: str) -> str:
        if not isinstance(token, str) or not 40 <= len(token) <= 128:
            return ""
        with self._lock:
            record = self._sessions.get(self._digest(token))
            if record is None or not revision or record[2] != revision:
                return ""
            return record[3]

    def revoke(self, token: str) -> None:
        if isinstance(token, str):
            with self._lock:
                self._sessions.pop(self._digest(token), None)

    def revoke_all(self) -> None:
        with self._lock:
            self._sessions.clear()

    def _expire(self, now: float) -> None:
        expired = [key for key, (created, last_seen, _revision, _actor)
                   in self._sessions.items()
                   if now - created >= _SESSION_ABSOLUTE_SECONDS
                   or now - last_seen >= _SESSION_IDLE_SECONDS]
        for key in expired:
            self._sessions.pop(key, None)


class LoginLimiter:
    """Bounded per-peer/account failure window for local dashboard login."""

    def __init__(self, *, clock=time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._failures: Dict[str, Deque[float]] = {}
        self._locked_until: Dict[str, float] = {}

    def blocked_for(self, key: str) -> float:
        now = self._clock()
        with self._lock:
            self._prune(now)
            return max(0.0, self._locked_until.get(key, 0.0) - now)

    def failure(self, key: str) -> float:
        now = self._clock()
        with self._lock:
            self._prune(now)
            if key not in self._failures and len(self._failures) >= _LOGIN_KEY_LIMIT:
                oldest = min(self._failures, key=lambda item: self._failures[item][-1])
                self._failures.pop(oldest, None)
                self._locked_until.pop(oldest, None)
            failures = self._failures.setdefault(key, deque())
            failures.append(now)
            if len(failures) >= _LOGIN_FAILURE_LIMIT:
                self._locked_until[key] = now + _LOGIN_LOCK_SECONDS
            return max(0.0, self._locked_until.get(key, 0.0) - now)

    def success(self, key: str) -> None:
        with self._lock:
            self._failures.pop(key, None)
            self._locked_until.pop(key, None)

    def _prune(self, now: float) -> None:
        for key, failures in list(self._failures.items()):
            while failures and now - failures[0] >= _LOGIN_WINDOW_SECONDS:
                failures.popleft()
            if not failures:
                self._failures.pop(key, None)
                self._locked_until.pop(key, None)
        for key, deadline in list(self._locked_until.items()):
            if deadline <= now:
                self._locked_until.pop(key, None)


@dataclass(frozen=True)
class DashboardLoginDecision:
    """Safe login outcome; the session token is never shown by repr."""

    outcome: str
    token: str = field(default="", repr=False)
    retry_after: int = 0


class DashboardAuthController:
    """Compose dashboard account, login limiter, and session state owners.

    The HTTP handler retains origin/content-type/body gates and serializes
    response cookies. This controller owns identity transitions and audit
    events for login, logout, and revision-bound session checks.
    """

    def __init__(self, admin_store: Any, sessions: SessionStore,
                 login_limiter: LoginLimiter, *, cookie_name: str,
                 audit: Any) -> None:
        self._admin_store = admin_store
        self._sessions = sessions
        self._login_limiter = login_limiter
        self._cookie_name = str(cookie_name)
        self._audit = audit

    def valid_session(self, cookie_header: str) -> bool:
        try:
            token = self._session_token(cookie_header)
            revision = self._admin_store.current_revision()
            return self._sessions.validate(token, revision)
        except (OSError, TypeError, ValueError):
            return False

    def session_actor(self, cookie_header: str) -> str:
        try:
            token = self._session_token(cookie_header)
            revision = self._admin_store.current_revision()
            return self._sessions.actor(token, revision)
        except (OSError, TypeError, ValueError):
            return ""

    def login(self, username: str, password: str, peer: str
              ) -> DashboardLoginDecision:
        limiter_key = str(peer) + ":" + username.strip().casefold()
        peer_key = str(peer) + ":*"
        wait = max(self._login_limiter.blocked_for(limiter_key),
                   self._login_limiter.blocked_for(peer_key))
        if wait > 0:
            self._audit("login_failure", outcome="failure", target="throttled")
            return DashboardLoginDecision(
                "throttled", retry_after=max(1, int(wait + 0.999)))

        try:
            accepted, revision = self._admin_store.authenticate(
                username, password)
        except Exception:
            accepted, revision = False, ""
        if not accepted:
            self._login_limiter.failure(limiter_key)
            self._login_limiter.failure(peer_key)
            self._audit("login_failure", outcome="failure")
            return DashboardLoginDecision("invalid")

        self._login_limiter.success(limiter_key)
        self._login_limiter.success(peer_key)
        token = self._sessions.create(revision, username.strip())
        self._audit("login_success", actor=username.strip())
        return DashboardLoginDecision("authenticated", token=token)

    def logout(self, cookie_header: str) -> str:
        actor = self.session_actor(cookie_header)
        try:
            token = self._session_token(cookie_header)
            self._sessions.revoke(token)
        except (TypeError, ValueError):
            pass
        self._audit("logout", actor=actor or "anonymous")
        return actor

    def _session_token(self, cookie_header: str) -> str:
        cookies = SimpleCookie()
        cookies.load(cookie_header or "")
        morsel = cookies.get(self._cookie_name)
        return morsel.value if morsel else ""
