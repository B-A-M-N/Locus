"""gateway.observability — operational views, health checks, durable audit.

Public API:
- :class:`OperationalViews` — the seven independent operational views.
- :class:`HealthService` — liveness vs readiness (per-provider-degradable).
- :class:`OperationalAuditLog` / :class:`OperationalAuditRecord` —
  durable, secret-scrubbing audit records (JSONL, injectable path).
- redaction helpers re-exported from :mod:`gateway.observability.redaction`.
"""

from gateway.observability.audit import (
    CATEGORY_ACCESS_POLICY,
    CATEGORY_CONFIGURATION,
    CATEGORY_CREDENTIAL_ROTATION,
    CATEGORY_GENERIC,
    DEFAULT_AUDIT_PATH,
    default_audit_path,
    OperationalAuditLog,
    OperationalAuditRecord,
)
from gateway.observability.health import (
    DEGRADED,
    HEALTHY,
    UNREADY,
    HealthService,
    ProviderHealthInput,
    ProviderHealthReporter,
    ROLE_CORE,
    ROLE_OPTIONAL,
    seed_provider_health,
)
from gateway.observability.redaction import (
    REDACTED,
    register_secret,
    scrub_structure,
    scrub_value,
)
from gateway.observability.views import OperationalViews

__all__ = [
    # health
    "HEALTHY",
    "DEGRADED",
    "UNREADY",
    "ROLE_CORE",
    "ROLE_OPTIONAL",
    "HealthService",
    "ProviderHealthInput",
    "ProviderHealthReporter",
    "seed_provider_health",
    # views
    "OperationalViews",
    # audit
    "CATEGORY_CONFIGURATION",
    "CATEGORY_CREDENTIAL_ROTATION",
    "CATEGORY_ACCESS_POLICY",
    "CATEGORY_GENERIC",
    "DEFAULT_AUDIT_PATH",
    "default_audit_path",
    "OperationalAuditLog",
    "OperationalAuditRecord",
    # redaction
    "REDACTED",
    "register_secret",
    "scrub_structure",
    "scrub_value",
]
