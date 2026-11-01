#!/usr/bin/env python3
"""Launch Locus with managed keys from ~/upgrade.txt.

This is the canonical implementation behind the historical ~/.fi-gateway
launcher. Secrets are read once into the process environment and never logged.
Existing ~/.fi-gateway state is reused in place; new installs use
~/.local/state/locus.
"""
import os
import secrets
import sys
import hashlib

KEYS_FILE = "/home/bamn/upgrade.txt"
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def bootstrap_repo_import_path():
    """Make gateway imports work when launched from the home shim."""
    if REPO not in sys.path:
        sys.path.insert(0, REPO)

LABEL_MAP = [
    ("JevSlot", "LOCUS_JEV_API_KEY"),
    ("openrouter1", "LOCUS_OPENROUTER_API_KEY"),
    ("-FI PROD", "LOCUS_API_KEY"),
    ("-FI STAGE", "LOCUS_STAGING_API_KEY"),
    ("Nvidia NIM2", "LOCUS_NVIDIA_NIM_API_KEY"),
    ("Freethemodel", "LOCUS_FREETHEAI_API_KEY"),
    ("Meta AI", "LOCUS_META_API_KEY"),
]

UPSTREAMS = (
    "staging=https://staging.freeinference.org,"
    "openrouter=https://openrouter.ai/api/v1,"
    "jev=https://openrouter.ai/api/v1,"
    "nvidia-nim=https://integrate.api.nvidia.com,"
    "freetheai=https://api.freetheai.org/v1,"
    "meta=https://api.meta.ai/v1"
)
PROVIDERS = (
    "freeinference=freeinference,"
    "staging=freeinference_staging,"
    "openrouter=openrouter,"
    "jev=openrouter_jev,"
    "nvidia-nim=nvidia_nim,"
    "freetheai=openai_compatible,"
    "meta=meta_model_api"
)
DEFAULT_PROVIDER_LIMITS = (
    "freeinference=96,freeinference_staging=96,meta_model_api=96,openrouter=64,openrouter_jev=64"
)


def _gateway_env(name, default=None):
    # Import after main() has placed the repository on sys.path. This launcher
    # is also invoked directly by absolute path from outside the checkout.
    from gateway.environment import gateway_env
    return gateway_env(name, default)


def _credential_fingerprint(value):
    """Stable, secret-free identity for startup provenance."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]


def _jev_slot_key(lines):
    """Find the exact JevSlot entry and reject ambiguous source files."""
    keys = []
    label = "JevSlot".casefold()
    for line in lines:
        fields = line.strip().split()
        if len(fields) > 1 and fields[-1].casefold() == label:
            keys.append(fields[0])
    if not keys:
        return None
    fingerprints = {_credential_fingerprint(key) for key in keys}
    if len(fingerprints) != 1:
        raise RuntimeError(
            "upgrade.txt contains conflicting JevSlot entries; refusing startup")
    return keys[0]


def load_keys():
    loaded = []
    with open(KEYS_FILE, encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    jev_source_key = _jev_slot_key(lines)
    jev_environment_key = os.environ.get("LOCUS_JEV_API_KEY", "").strip()
    if (jev_source_key and jev_environment_key
            and _credential_fingerprint(jev_source_key)
            != _credential_fingerprint(jev_environment_key)):
        raise RuntimeError(
            "LOCUS_JEV_API_KEY conflicts with the JevSlot entry in "
            "upgrade.txt; refusing startup")
    for line in lines:
        line = line.strip()
        if not line:
            continue
        fields = line.split()
        normalized_fields = [field.casefold() for field in fields]
        for needle, env in LABEL_MAP:
            label_fields = needle.casefold().split()
            if (len(fields) > len(label_fields)
                    and normalized_fields[-len(label_fields):] == label_fields
                    and not os.environ.get(env)):
                os.environ[env] = fields[0]
                loaded.append(env)
                break
    selected_jev_key = os.environ.get("LOCUS_JEV_API_KEY", "").strip()
    if selected_jev_key:
        os.environ["LOCUS_JEV_CREDENTIAL_SOURCE_LABEL"] = (
            "JevSlot" if jev_source_key else "environment")
        os.environ["LOCUS_JEV_CREDENTIAL_FINGERPRINT"] = (
            _credential_fingerprint(selected_jev_key))
    return loaded


def require_dedicated_jev_credential():
    """Fail closed instead of borrowing the general OpenRouter key.

    Jev is a separate provider account even though it shares OpenRouter's
    API host. Its key controls quota and billing for ``typesafe/jev-latest``;
    using the general OpenRouter key silently crosses that account boundary.
    """
    if not os.environ.get("LOCUS_JEV_API_KEY", "").strip():
        raise RuntimeError(
            "LOCUS_JEV_API_KEY is required for the Jev route; refusing to "
            "reuse LOCUS_OPENROUTER_API_KEY")


def configure_provider_limit_defaults():
    """Give each active upstream its own cap unless the operator set one.

    Preserve both canonical and legacy explicit values. The total gateway
    ceiling remains the final aggregate bound.
    """
    if _gateway_env("PROVIDER_LIMITS") is None:
        os.environ["LOCUS_PROVIDER_LIMITS"] = DEFAULT_PROVIDER_LIMITS


def configure_retry_safety_default():
    """Select the non-replay policy unless an operator explicitly chose one.

    A received generic 429 is ambiguous execution evidence; allowing the
    compatibility retry contract by accident can turn one inference into a
    second billable provider dispatch. Preserve explicit canonical or legacy
    overrides, but make the bundled production launcher choose v2 by default.
    """
    if (_gateway_env("LIFECYCLE_V2") is None
            and _gateway_env("LEGACY_UNKNOWN_RETRY") is None):
        os.environ["LOCUS_LIFECYCLE_V2"] = "1"


def state_directory():
    legacy = os.path.join(os.path.expanduser("~"), ".fi-gateway")
    if os.path.isdir(legacy):
        return legacy
    path = os.path.join(os.path.expanduser("~"), ".local", "state", "locus")
    os.makedirs(path, mode=0o700, exist_ok=True)
    os.chmod(path, 0o700)
    return path


def load_or_create_status_secret(state):
    """Provide a separate, stable status API credential for the dashboard."""
    configured = _gateway_env("STATUS_API_KEY", "") or ""
    if configured:
        os.environ["LOCUS_STATUS_API_KEY"] = configured
        return configured

    path = os.path.join(state, "status_secret")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            secret = fh.read().strip()
    else:
        secret = secrets.token_urlsafe(32)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(secret + "\n")
    os.chmod(path, 0o600)
    os.environ["LOCUS_STATUS_API_KEY"] = secret
    return secret


def main():
    bootstrap_repo_import_path()
    port = 18769
    args = sys.argv[1:]
    for index, arg in enumerate(args[:-1]):
        if arg == "--port":
            port = int(args[index + 1])
    loaded = load_keys()
    require_dedicated_jev_credential()
    configure_provider_limit_defaults()
    configure_retry_safety_default()
    optional = {"LOCUS_STAGING_API_KEY"}
    missing = [env for _, env in LABEL_MAP
               if env not in optional and not os.environ.get(env)]
    os.environ["LOCUS_UPSTREAMS"] = UPSTREAMS
    os.environ["LOCUS_ENVIRONMENT_PROVIDERS"] = PROVIDERS
    os.environ.setdefault("LOCUS_PORT", str(port))
    os.environ.setdefault("LOCUS_BIND", "127.0.0.1")
    state = state_directory()
    load_or_create_status_secret(state)
    secret_path = os.path.join(state, "client_secret")
    if os.path.exists(secret_path):
        with open(secret_path, encoding="utf-8") as fh:
            saved = fh.read().strip()
        client_secret = saved.split(":", 1)[1] if ":" in saved else saved
    else:
        client_secret = secrets.token_urlsafe(24)
    os.environ["LOCUS_CLIENT_CREDENTIALS"] = "local:%s" % client_secret
    with open(secret_path, "w", encoding="utf-8") as fh:
        fh.write("local:%s\n" % client_secret)
    os.chmod(secret_path, 0o600)
    os.environ["LOCUS_LOG_FILE"] = os.path.join(state, "gateway-requests.jsonl")
    os.chdir(REPO)
    print("keys loaded: %s" % ", ".join(sorted(loaded)), flush=True)
    if missing:
        print("missing: %s" % ", ".join(missing), flush=True)
    print("client credential name: local", flush=True)
    print("gateway port: %s" % os.environ["LOCUS_PORT"], flush=True)
    from gateway.runtime.entrypoint import main as gateway_main
    sys.argv = ["locus"]
    gateway_main()


if __name__ == "__main__":
    main()
