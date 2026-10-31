"""Scoped lease for one managed credential version."""
from __future__ import annotations

from gateway.credentials.store import CredentialRecord, CredentialUnavailable, SecretValue

class CredentialLease:
    """A scoped, single-release lease on one credential version.

    Entering the lease acquires the in-flight count; leaving it releases the
    count EXACTLY once. It is a context manager, so the release is bound to
    the scope of a ``with`` block rather than to a particular error branch:

        with manager.lease(record):
            ...  # every return and every exception releases the lease

    The lease is idempotent on exit: closing it twice releases once. That
    makes it safe for a caller that releases in a ``finally`` AND lets the
    scope exit do it too.

    ``secret()`` resolves the secret through the acquired lease, so the
    normal managed execution path never handles an unleased secret.
    """

    __slots__ = ("_manager", "_record", "_released", "_secret")

    def __init__(self, manager: "CredentialManager",
                 record: CredentialRecord) -> None:
        self._manager = manager
        self._record = record
        self._released = False
        self._secret: SecretValue | None = None
        # Acquiring here (rather than in a separate manager method) keeps
        # the manager's PUBLIC API surface unchanged: the lease is the only
        # new object, and the manager still exposes exactly acquire() /
        # release() for in-flight accounting.
        manager.acquire(record)

    def secret(self) -> SecretValue:
        """The secret for the leased version.

        A lease created by ``lease_for_target`` carries the secret resolved
        atomically with the lease itself; otherwise it is read from the
        store on first use (emergency revocation or purging may raise
        :class:`CredentialUnavailable` here, which the caller must treat
        as a gateway-side failure, never as a fallback to another key).
        """
        cached = self._secret
        if cached is not None:
            return cached
        return self._manager.secret_for(self._record)

    @property
    def record(self) -> CredentialRecord:
        """The leased credential record."""
        return self._record

    @property
    def released(self) -> bool:
        """True once the lease has released its in-flight count."""
        return self._released

    def release(self) -> None:
        """Release the lease. Idempotent: a second call does nothing."""
        if self._released:
            return
        self._released = True
        self._manager.release(self._record)

    # Context-manager protocol: the scope exit releases the lease.
    def __enter__(self) -> "CredentialLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.release()
        return False

