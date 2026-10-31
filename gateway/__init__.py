"""Decomposed Locus gateway modules.

fi_gateway.py remains a compatibility launcher that re-exports from these
packages so existing clients and deployment commands keep working.
"""

from gateway.environment import normalize_gateway_environment

# Must run before leaf modules inspect environment settings at import time.
normalize_gateway_environment()
