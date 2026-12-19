#!/usr/bin/env python3
"""Launch Locus with environment or systemd-managed credentials.

This is the canonical implementation behind the historical ~/.fi-gateway
launcher. Secrets are read from the process environment or the protected
systemd credentials directory and never logged. The old shared plaintext
upgrade.txt file is deliberately not a credential source.
Existing ~/.fi-gateway state is reused in place; new installs use
~/.local/state/locus.

Operator CLI arguments are forwarded to the gateway entrypoint, so
gateway flags (notably ``--config``) reach the real parser; a
``LOCUS_CONFIG_FILE`` environment variable is an alternative config
source with lower precedence than an explicit ``--config``.
"""
import os
import secrets
import stat
import sys
import hashlib
from pathlib import Path

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# An immutable release directory carries the identity of the source it was
# built from. The gateway resolves its commit from Git metadata, which an
# immutable snapshot does not have, so without this the startup receipt
# would report deployed_commit="unknown" and fail the deployment plan's
# own cutover gate (a receipt must carry the expected source identity and
# release ID before traffic is resumed).
RELEASE_MANIFEST_NAME = "release_manifest.json"


def load_release_manifest():
    """Read the staged release manifest, if this tree is a staged release.

    Returns a dict with at least ``source_commit`` and ``release_id``, or
    an empty dict when the manifest is absent or unreadable. A malformed
    manifest is ignored rather than fatal: the gateway must still start and
    report what it can, and the receipt stays truthful by omission.
    """
    import json

    path = os.path.join(REPO, RELEASE_MANIFEST_NAME)
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    return data


def _running_code_identity():
    """Determistic identity of the source tree that is actually running."""
    try:
        from gateway.runtime.deployment_identity import startup_build_identity
        _commit, digest = startup_build_identity()
        return digest
    except Exception:
        return ""


def _verified_release_artifacts():
    """The deployed-artifact verification of this release root."""
    try:
        from gateway.runtime.deployment_identity import verified_release_artifacts
        return verified_release_artifacts(REPO)
    except Exception:
        return {"state": "failed", "verified": False, "problems": [
            "the deployed artifacts could not be verified"]}


def publish_release_identity():
    """Publish the staged release identity into the environment.

    Only fills in values that are not already set, so an operator's
    explicit ``LOCUS_BUILD_COMMIT`` / ``LOCUS_RELEASE_ID`` always wins.

    The manifest's claimed commit is NOT trusted on its own: a manifest is
    a plain file in the release directory, so it could claim a commit that
    does not match the code actually running. Publishing it unchecked would
    make the startup receipt assert an identity the release does not have,
    which is exactly the property the cutover gate exists to establish.

    So the manifest's recorded code identity is compared against the
    identity computed from the running source. They must match, or the
    identity is withheld and the mismatch is reported. Withholding is the
    fail-closed direction: the receipt then reports "unknown" and the
    cutover gate fails loudly instead of passing on a false identity.

    The DEPLOYED ARTIFACTS are verified as well: the code digest covers
    the Python sources only, so a release whose dashboard assets or
    sidecar executable were altered must not publish an identity either.
    """
    manifest = load_release_manifest()
    if not manifest:
        return {}
    commit = str(manifest.get("source_commit") or "").strip()
    release_id = str(manifest.get("release_id") or "").strip()
    claimed_identity = str(manifest.get("code_identity") or "").strip()

    if claimed_identity:
        actual_identity = _running_code_identity()
        if not actual_identity:
            print("release identity: UNVERIFIED (could not compute the "
                  "running source identity); withholding the manifest "
                  "identity", flush=True)
            return {}
        if actual_identity != claimed_identity:
            print("release identity: MISMATCH (manifest claims %s, running "
                  "source is %s); withholding the manifest identity"
                  % (claimed_identity[:16], actual_identity[:16]), flush=True)
            return {}
    else:
        print("release identity: UNVERIFIED (manifest records no code "
              "identity); withholding the manifest identity", flush=True)
        return {}

    artifacts = _verified_release_artifacts()
    if artifacts.get("state") != "verified":
        problems = "; ".join(artifacts.get("problems") or
                             ["the deployed artifacts are unverified"])
        print("release identity: UNVERIFIED (%s); withholding the manifest "
              "identity" % problems[:400], flush=True)
        return {}

    if commit and not os.environ.get("LOCUS_BUILD_COMMIT"):
        os.environ["LOCUS_BUILD_COMMIT"] = commit
    if release_id and not os.environ.get("LOCUS_RELEASE_ID"):
        os.environ["LOCUS_RELEASE_ID"] = release_id
    return manifest


def bootstrap_repo_import_path():
    """Make gateway imports work when launched from the home shim.

    The managed release directory must be the FIRST entry on sys.path, so
    the running source is the tree this launcher ships. `REPO` can already
    be present (a PYTHONPATH entry, or a repeated bootstrap), and simply
    leaving it where it is lets another path -- notably the empty string,
    which resolves against the current working directory -- win the import
    and shadow the release. That would make the running source a DIFFERENT
    tree than the one the manifest describes, and the identity check in
    publish_release_identity() would then (correctly) withhold the
    identity. So REPO is moved to the front rather than merely added.
    """
    while REPO in sys.path:
        sys.path.remove(REPO)
    sys.path.insert(0, REPO)

# systemd LoadCredential= entries are private, read-only files in
# $CREDENTIALS_DIRECTORY. Each provider identity has its own file so staging,
# Jev, and production cannot accidentally share a key by label or fallback.
SYSTEMD_CREDENTIAL_FILES = {
    "LOCUS_JEV_API_KEY": "jev-api-key",
    "LOCUS_OPENROUTER_API_KEY": "openrouter-api-key",
    "LOCUS_API_KEY": "freeinference-production-api-key",
    "LOCUS_STAGING_API_KEY": "freeinference-staging-api-key",
    "LOCUS_NVIDIA_NIM_API_KEY": "nvidia-nim-api-key",
    "LOCUS_FREETHEAI_API_KEY": "freetheai-api-key",
    "LOCUS_META_API_KEY": "meta-api-key",
}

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
#: The BOOTSTRAP provider ceilings the launcher applies when the operator
#: configured none. These are a SAFETY BOUND, not a calibrated throughput
#: claim: no provider is qualified for concurrency until a measurement
#: exists, so an unqualified provider never receives more than the
#: route-level model ceiling and cannot monopolise admission while it is
#: unproven. A measured limit replaces one of these through
#: ``LOCUS_PROVIDER_LIMITS``; the launcher never overwrites an operator's
#: own value.
DEFAULT_PROVIDER_LIMITS = (
    "freeinference=32,freeinference_staging=32,meta_model_api=32,"
    "openrouter=32,openrouter_jev=32"
)


def _gateway_env(name, default=None):
    # Import after main() has placed the repository on sys.path. This launcher
    # is also invoked directly by absolute path from outside the checkout.
    from gateway.environment import gateway_env
    return gateway_env(name, default)


def _credential_fingerprint(value):
    """Stable, secret-free identity for startup provenance."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]


def _read_systemd_credential(directory, filename, environment_name):
    """Read one bounded, regular, non-symlink credential file safely."""
    path = os.path.join(directory, filename)
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return ""
    except OSError as exc:
        raise RuntimeError(
            f"systemd credential {filename!r} for {environment_name} "
            f"could not be opened ({type(exc).__name__})") from None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise RuntimeError(
                f"systemd credential {filename!r} for {environment_name} "
                "must be a regular file")
        if info.st_size > 8192:
            raise RuntimeError(
                f"systemd credential {filename!r} for {environment_name} "
                "exceeds the 8192-byte limit")
        with os.fdopen(fd, "rb", closefd=True) as stream:
            fd = -1
            raw = stream.read(8193)
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > 8192:
        raise RuntimeError(
            f"systemd credential {filename!r} for {environment_name} "
            "exceeds the 8192-byte limit")
    try:
        value = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise RuntimeError(
            f"systemd credential {filename!r} for {environment_name} "
            "must contain UTF-8 text") from None
    if not value:
        raise RuntimeError(
            f"systemd credential {filename!r} for {environment_name} is empty")
    return value


def load_keys(credentials_directory=None):
    """Load absent provider keys from systemd's protected credential mount.

    Explicit canonical or compatibility environment values win. No shared
    plaintext file, alternate provider key, or other route is a fallback.
    """
    loaded = []
    directory = (credentials_directory if credentials_directory is not None
                 else os.environ.get("CREDENTIALS_DIRECTORY", ""))
    if directory:
        try:
            directory_info = os.stat(directory, follow_symlinks=False)
        except OSError as exc:
            raise RuntimeError(
                "CREDENTIALS_DIRECTORY is unavailable "
                f"({type(exc).__name__})") from None
        if not stat.S_ISDIR(directory_info.st_mode):
            raise RuntimeError("CREDENTIALS_DIRECTORY must be a real directory")
        for environment_name, filename in SYSTEMD_CREDENTIAL_FILES.items():
            if _gateway_env(environment_name) is not None:
                continue
            value = _read_systemd_credential(
                directory, filename, environment_name)
            if value:
                os.environ[environment_name] = value
                loaded.append(environment_name)
    selected_jev_key = (_gateway_env("JEV_API_KEY", "") or "").strip()
    if selected_jev_key:
        os.environ["LOCUS_JEV_CREDENTIAL_SOURCE_LABEL"] = (
            "systemd:jev-api-key"
            if "LOCUS_JEV_API_KEY" in loaded else "environment")
        os.environ["LOCUS_JEV_CREDENTIAL_FINGERPRINT"] = (
            _credential_fingerprint(selected_jev_key))
    return loaded


def require_dedicated_jev_credential():
    """Fail closed instead of borrowing the general OpenRouter key.

    Jev is a separate provider account even though it shares OpenRouter's
    API host. Its key controls quota and billing for ``typesafe/jev-latest``;
    using the general OpenRouter key silently crosses that account boundary.
    """
    if not (_gateway_env("JEV_API_KEY", "") or "").strip():
        raise RuntimeError(
            "LOCUS_JEV_API_KEY is required for the Jev route; refusing to "
            "reuse LOCUS_OPENROUTER_API_KEY")


def configured_provider_key_environments():
    """Return exact provider-key variables for the configured route topology."""
    from gateway.config_routes import parse_environment_providers, parse_upstream_spec

    primary = (_gateway_env("PROVIDER_ID", "freeinference") or "freeinference").strip()
    upstreams = parse_upstream_spec(_gateway_env("UPSTREAMS", "") or "")
    providers = parse_environment_providers(
        _gateway_env("ENVIRONMENT_PROVIDERS", "") or "")
    environments = [primary, *(name for name in upstreams if name != primary)]
    required = []
    jev_required = False
    for environment in environments:
        suffix = environment.upper().replace("-", "_")
        exact_key = f"LOCUS_{suffix}_API_KEY"
        candidates = [exact_key]
        if environment == primary:
            candidates.append("LOCUS_API_KEY")
        if not any((_gateway_env(name, "") or "").strip()
                   for name in candidates):
            required.append(candidates[-1] if environment == primary else exact_key)
        provider = providers.get(environment, primary if environment == primary
                                  else "")
        if environment.casefold() == "jev" or provider == "openrouter_jev":
            jev_required = True
    return tuple(required), jev_required


def configure_provider_limit_defaults():
    """Give each active upstream its own cap unless the operator set one.

    Preserve both canonical and legacy explicit values. The total gateway
    ceiling remains the final aggregate bound.

    The bundled values are a bootstrap SAFETY BOUND, not a calibrated
    throughput claim, so the operator is told: a provider ceiling that no
    measurement qualified is a bound, not evidence of what the provider
    sustains. Measured limits replace them through
    ``LOCUS_PROVIDER_LIMITS``.
    """
    if _gateway_env("PROVIDER_LIMITS") is None:
        os.environ["LOCUS_PROVIDER_LIMITS"] = DEFAULT_PROVIDER_LIMITS
        print("provider limits: bootstrap safety bounds (%s); these are not "
              "calibrated throughput -- set LOCUS_PROVIDER_LIMITS from "
              "measured limits" % DEFAULT_PROVIDER_LIMITS, flush=True)


def configure_route_defaults():
    """Apply bundled route topology only when the operator left it unset."""
    if _gateway_env("UPSTREAMS") is None:
        os.environ["LOCUS_UPSTREAMS"] = UPSTREAMS
    if _gateway_env("ENVIRONMENT_PROVIDERS") is None:
        os.environ["LOCUS_ENVIRONMENT_PROVIDERS"] = PROVIDERS


def configure_client_credential_default(state):
    """Create the local compatibility credential only when none was supplied.

    The configured string may contain several named credentials. Do not
    rewrite it or its aliases; the gateway config loader owns their parsing
    and validation.
    """
    if _gateway_env("CLIENT_CREDENTIALS") is not None:
        return False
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
    return True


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


def _validate_state_path(path, *, trusted_root=os.path.sep):
    """Reject symlink, foreign-owner and writable-parent traversal."""
    path = os.path.abspath(os.fspath(path))
    root = Path(trusted_root).resolve()
    try:
        relative = Path(path).relative_to(root)
    except ValueError:
        raise RuntimeError("LOCUS_STATE_DIR escapes its trusted parent") from None
    if not relative.parts:
        raise RuntimeError("LOCUS_STATE_DIR cannot be the trusted parent")
    current = root
    uid = os.geteuid()
    for index, part in enumerate(relative.parts):
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise RuntimeError("LOCUS_STATE_DIR contains an unsafe path component")
        is_final = index == len(relative.parts) - 1
        if is_final:
            if info.st_uid != uid:
                raise RuntimeError(
                    "LOCUS_STATE_DIR must be a directory owned by the service user")
            continue
        if info.st_uid not in (0, uid):
            raise RuntimeError("LOCUS_STATE_DIR has an untrusted parent owner")
        writable = info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
        sticky_root = info.st_uid == 0 and bool(info.st_mode & stat.S_ISVTX)
        if writable and not sticky_root:
            raise RuntimeError("LOCUS_STATE_DIR has a writable parent component")


def state_directory(*, create=True):
    from gateway.state_paths import launcher_state_dir, state_dir_is_configured

    try:
        configured = state_dir_is_configured()
    except ValueError as exc:
        raise RuntimeError(str(exc)) from None
    if configured:
        path = launcher_state_dir()
        _validate_state_path(path)
        # Systemd StateDirectory provisions the final directory. Do not
        # synthesize a missing parent chain from the launcher: its ownership
        # and permissions belong to the service manager's unit contract.
        if not path.parent.is_dir():
            raise RuntimeError(
                "LOCUS_STATE_DIR parent is unavailable; provision it with the service unit")
        if not create:
            return str(path)
        path.mkdir(mode=0o700, exist_ok=True)
        _validate_state_path(path)
        os.chmod(path, 0o700, follow_symlinks=False)
        return str(path)

    path = str(launcher_state_dir())
    if os.path.isdir(path):
        return path
    if not create:
        return path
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


def _option_value(args, name):
    """Return the value of ``--name VALUE`` / ``--name=VALUE`` in argv."""
    for index, arg in enumerate(args):
        if arg == name:
            if index + 1 < len(args):
                return args[index + 1]
            return None
        if arg.startswith(name + "="):
            return arg.split("=", 1)[1]
    return None


def _with_option(args, name, value):
    """Return argv with ``name`` set to ``value``, replacing any present form."""
    forwarded = list(args)
    for index, arg in enumerate(forwarded):
        if arg == name:
            if index + 1 < len(forwarded):
                forwarded[index + 1] = value
            else:
                forwarded[index] = f"{name}={value}"
            return forwarded
        if arg.startswith(name + "="):
            forwarded[index] = f"{name}={value}"
            return forwarded
    forwarded.extend([name, value])
    return forwarded


def resolve_config_file(args):
    """Resolve the TOML config source: CLI ``--config`` wins, then
    ``LOCUS_CONFIG_FILE``, then none (env-only startup). The returned path
    is absolute so it keeps pointing at the operator's file after the
    launcher chdirs into the release directory."""
    cli_config = _option_value(args, "--config")
    if cli_config is not None:
        return cli_config
    env_config = (os.environ.get("LOCUS_CONFIG_FILE", "") or "").strip()
    return env_config or None


def validate_config_file(path):
    """Fail fast when the resolved config file is unusable or invalid.

    Run the canonical config parser and its schema checks before credentials
    are loaded or local state is created. The CLI parses the file again when
    it builds the serving generation; this preflight prevents a malformed
    file from causing launcher side effects before that later rejection.
    """
    if not path:
        return
    if not os.path.isfile(path):
        print(f"locus: configuration file does not exist: {path}",
              file=sys.stderr, flush=True)
        raise SystemExit(2)
    try:
        with open(path, "rb"):
            pass
    except OSError as error:
        print(f"locus: configuration file is not readable: {path} "
              f"({type(error).__name__})", file=sys.stderr, flush=True)
        raise SystemExit(2)
    try:
        from gateway.config import build_config_from_file
        from gateway.config_file import declared_model_specs
        from gateway.config_validation import validate_gateway_config

        # The launcher creates a local compatibility client credential after
        # state setup when none was supplied. Model that future default while
        # validating the file, without persisting a placeholder in this
        # process environment or weakening the configured candidate checks.
        generated_default = _gateway_env("CLIENT_CREDENTIALS") is None
        previous_credential = os.environ.get("LOCUS_CLIENT_CREDENTIALS")
        if generated_default:
            os.environ["LOCUS_CLIENT_CREDENTIALS"] = "local:test-preflight"
        try:
            candidate = build_config_from_file(path)
        finally:
            if generated_default:
                if previous_credential is None:
                    os.environ.pop("LOCUS_CLIENT_CREDENTIALS", None)
                else:
                    os.environ["LOCUS_CLIENT_CREDENTIALS"] = previous_credential
        validate_gateway_config(candidate)
        declared_model_specs(candidate)
    except (OSError, ValueError) as error:
        # Config parser/validator messages contain field names and bounded
        # values, never secret material. Keep the launch failure concise.
        print(f"locus: invalid configuration file: {error}",
              file=sys.stderr, flush=True)
        raise SystemExit(2) from None


def main():
    bootstrap_repo_import_path()
    port = None
    args = sys.argv[1:]
    for index, arg in enumerate(args[:-1]):
        if arg == "--port":
            port = int(args[index + 1])
    # Resolve and validate the config source before any key loading or
    # listener startup, then forward the operator's arguments so gateway
    # flags (notably --config) reach the real gateway parser.
    config_file = resolve_config_file(args)
    validate_config_file(config_file)
    forwarded_args = list(args)
    if config_file:
        forwarded_args = _with_option(
            forwarded_args, "--config", os.path.abspath(config_file))
    manifest = publish_release_identity()
    loaded = load_keys()
    configure_provider_limit_defaults()
    configure_retry_safety_default()
    configure_route_defaults()
    missing, jev_required = configured_provider_key_environments()
    manager_enabled = (_gateway_env("CREDENTIAL_MANAGER", "0") or "0").strip() == "1"
    if jev_required and not manager_enabled:
        require_dedicated_jev_credential()
    if manager_enabled:
        missing = []
    if port is not None:
        # An explicit CLI port is an operator choice and takes precedence.
        os.environ["LOCUS_PORT"] = str(port)
    elif _gateway_env("PORT") is None:
        os.environ["LOCUS_PORT"] = "18769"
    if _gateway_env("BIND") is None:
        os.environ["LOCUS_BIND"] = "127.0.0.1"
    state = state_directory()
    load_or_create_status_secret(state)
    generated_client_credential = configure_client_credential_default(state)
    if _gateway_env("LOG_FILE") is None:
        os.environ["LOCUS_LOG_FILE"] = os.path.join(
            state, "gateway-requests.jsonl")
    os.chdir(REPO)
    print("keys loaded: %s" % ", ".join(sorted(loaded)), flush=True)
    if missing:
        print("missing route credentials: %s" % ", ".join(missing), flush=True)
    print("client credential configuration: %s" % (
        "local default" if generated_client_credential
        else "operator-supplied"), flush=True)
    print("gateway port: %s" % os.environ["LOCUS_PORT"], flush=True)
    if manifest:
        # The staged manifest pins the identity of the release. Report it
        # so the operator can compare the running artifact against the
        # qualified artifact before resuming traffic.
        print("release id: %s" % manifest.get("release_id", ""), flush=True)
        print("release source commit: %s" % manifest.get("source_commit", ""),
              flush=True)
    from gateway.runtime.entrypoint import main as gateway_main
    # The gateway entrypoint main(argv) forwards to the operator CLI and
    # the gateway parser, which owns --config (and every other flag).
    # sys.argv is normalized so nothing downstream re-reads the raw
    # launcher invocation; forwarded_args carries the operator's flags.
    sys.argv = ["locus"]
    gateway_main(forwarded_args)


if __name__ == "__main__":
    main()
