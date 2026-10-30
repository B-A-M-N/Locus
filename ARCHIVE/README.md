# Archived monolithic gateway

`fi_gateway.py` is the legacy monolithic implementation from commit
`e16cef707367dc87a30d272b20cd8b93a7396593`. It is retained for reference.

The active implementation lives in `gateway/`, with startup and HTTP handler
wiring in `gateway/runtime/entrypoint.py`. The root `fi_gateway.py` is a small
compatibility launcher. Production does not import this archive.
