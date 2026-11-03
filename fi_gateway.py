#!/usr/bin/env python3
"""Compatibility import and launcher for the historical FI module name."""

import sys
from gateway.runtime import entrypoint as _entrypoint

if __name__ == "__main__":
    _entrypoint.main()
else:
    # Preserve historical imports and monkeypatches against one runtime module.
    sys.modules[__name__] = _entrypoint
