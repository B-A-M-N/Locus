#!/usr/bin/env python3
"""Copy verifier-only application-key records from JSON to SQLite."""
from __future__ import annotations

import argparse

from gateway.credentials.sqlite_client_api_keys import (
    migrate_json_client_api_key_store,
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-json", required=True)
    parser.add_argument("--destination-sqlite", required=True)
    args = parser.parse_args()
    count = migrate_json_client_api_key_store(
        args.source_json, args.destination_sqlite)
    print(f"Migrated {count} verifier-only application-key records.")
    print("Set LOCUS_CLIENT_KEY_STORE to the SQLite destination and restart.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
