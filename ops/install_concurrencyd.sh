#!/bin/sh
# Install the concurrencyd sidecar binary and (optionally) its unit.
#
# The daemon is a Go program built from the `concurrency/` module. The
# unit expects it at /usr/local/bin/concurrencyd.
#
# Usage:
#   ops/install_concurrencyd.sh              # build and install the binary
#   ops/install_concurrencyd.sh --unit       # also install the unit
#
# Run as root for the install. The build needs a writable GOCACHE.
#
# WHAT THIS INSTALLER DOES NOT OWN
#
# The RELEASE installer publishes the sidecar as a symlink at the
# binary path that resolves through the ACTIVE release
# (/usr/local/share/locus/current/bin/concurrencyd). That link is
# owned by the release: replacing it with a real file would take the
# sidecar out of the release that was verified, and the next release
# activation would find a path it does not own. So this installer
# REFUSES a release-managed link and names the owner; a release is
# installed with ops/install_locus_release.sh.
#
# A LEGACY installation -- a real file at the binary path, made
# before the versioned release existed -- is still migrated here: the
# previous executable is PRESERVED first, so the migration is
# reversible, and the new executable is built beside the path and
# moved into place, so a failed build never truncates the installed
# binary.

set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
BIN=/usr/local/bin/concurrencyd
UNIT_SRC="$ROOT/ops/systemd/locus-concurrencyd.service"
UNIT_DST=/etc/systemd/system/locus-concurrencyd.service
#: The release prefix. A binary link resolving into it is RELEASE
#: MANAGED and belongs to the release installer.
RELEASE_PREFIX=/usr/local/share/locus
#: Where a replaced LEGACY executable is preserved.
LEGACY_DIR="$RELEASE_PREFIX/legacy"

if [ "$(id -u)" -ne 0 ]; then
    echo "install_concurrencyd.sh must run as root" >&2
    exit 1
fi

# Whether the binary path is owned by the release installer.
#
# A link that resolves into the release tree is release managed: the
# release installer publishes it, the release manifest covers the
# executable it names, and the activation swaps it with the release.
# A RELATIVE link is resolved against the link's own directory, so a
# link written relative to its target is recognized too.
binary_path_is_release_managed() {
    _p="$1"
    [ -L "$_p" ] || return 1
    _t=$(readlink "$_p" 2>/dev/null || echo "")
    [ -n "$_t" ] || return 1
    case "$_t" in
        /*) _abs="$_t" ;;
        *)  _abs="$(dirname "$_p")/$_t" ;;
    esac
    case "$_abs" in
        "$RELEASE_PREFIX"/*) return 0 ;;
    esac
    return 1
}

# The guard: refuse a path this installer does not own.
#
# A release-managed link belongs to the release installer, and a link
# to anything else belongs to whoever put it there. Neither may be
# replaced by a real file: the sidecar would stop being the
# executable the release verified.
guard_binary_path() {
    if binary_path_is_release_managed "$BIN"; then
        echo "$BIN is managed by the release installer: it resolves through" >&2
        echo "the active release under $RELEASE_PREFIX." >&2
        echo "Refusing to replace it. Install the release instead:" >&2
        echo "  ops/install_locus_release.sh" >&2
        return 1
    fi
    if [ -L "$BIN" ]; then
        echo "$BIN is a symlink this installer does not own; refusing to" >&2
        echo "replace it. Remove it deliberately if the legacy path is meant." >&2
        return 1
    fi
    return 0
}

# The build cache must be writable; the default location is not always.
: "${GOCACHE:=${TMPDIR:-/tmp}/locus-concurrencyd-gocache}"
export GOCACHE

# The guard runs before anything is written: a refused path must leave
# the installation exactly as it was.
if ! guard_binary_path; then
    exit 1
fi


# ---- the legacy migration ------------------------------------------------

# A real executable at the binary path is a LEGACY installation. It is
# preserved BEFORE it is replaced: the copy is rollback material, and
# it is never deleted as part of error handling.
LEGACY_BACKUP=""
if [ -e "$BIN" ]; then
    install -d -m 0755 "$LEGACY_DIR"
    LEGACY_BACKUP="$LEGACY_DIR/concurrencyd.$(date +%s).$$"
    if ! cp -p "$BIN" "$LEGACY_BACKUP"; then
        echo "could not preserve the existing executable at $BIN;" >&2
        echo "refusing an implicit legacy migration" >&2
        exit 1
    fi
    chmod 0755 "$LEGACY_BACKUP"
    echo "preserved the legacy executable at $LEGACY_BACKUP"
fi

# The executable is built BESIDE the path and moved into place, so a
# failed build never truncates the installed binary.
BUILD_OUT="$BIN.build.$$"
trap 'rm -f "$BUILD_OUT"' EXIT INT TERM
echo "building concurrencyd..."
( cd "$ROOT/concurrency" && go build -trimpath -o "$BUILD_OUT" ./cmd/concurrencyd )
chmod 0755 "$BUILD_OUT"
mv -f "$BUILD_OUT" "$BIN"
trap - EXIT INT TERM
echo "installed $BIN"

if [ "${1:-}" = "--unit" ]; then
    install -m 0644 "$UNIT_SRC" "$UNIT_DST"
    echo "installed $UNIT_DST"
    systemctl daemon-reload
    echo
    echo "The unit ships with its identities UNSET and fails closed."
    echo "Set them in a drop-in before starting:"
    echo "  systemctl edit locus-concurrencyd"
    echo "  [Service]"
    echo "  Environment=LOCUS_SOCKET_GID=<locus-gateway gid>"
    echo "  Environment=LOCUS_WORKER_UIDS=<locus-gateway uid>"
    echo "  Environment=LOCUS_OPERATOR_UIDS=<locus-operator uid>"
    echo
    echo "The accounts must exist first:"
    echo "  ops/provision_concurrencyd_accounts.sh"
fi
