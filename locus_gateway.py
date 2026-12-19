#!/usr/bin/env python3
"""Canonical Python entry point for Locus."""

import sys

from gateway.runtime import entrypoint as _entrypoint

if __name__ == "__main__":
    sys.exit(_entrypoint.main())
else:
    # Share one runtime module so embedded callers and monkeypatches keep the
    # same behavior as the command-line entry point.
    sys.modules[__name__] = _entrypoint
