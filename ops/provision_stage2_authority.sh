#!/bin/sh
# Stage 2 provisioning for the Go concurrency authority plane.
#
# WHAT THIS SCRIPT IS
#
# The Stage 2 command sequence for the three service accounts the
# authority plane separates:
#
#   locus-concurrencyd : owns the sidecar and its durable state
#   locus-gateway      : the serving gateway (a WORKER identity)
#   locus-operator     : the operator control plane (an OPERATOR identity)
#
# It is PREPARED, NOT EXECUTED: running it is a separate, explicitly
# authorized operation (see the activation plan's Stage 2). Every step
# is idempotent, so a re-run creates only what is missing.
#
# WHAT IT DOES NOT DO
#
# It does NOT start the sidecar or the broker: Stage 3 owns the
# isolated sidecar qualification and the first real start. It does NOT
# touch the serving gateway's own unit, its release, its state
# directory or its control socket: the live deployment runs from a
# private user's home (a USER unit), and the authority plane here is a
# separate SYSTEM-unit deployment under /usr/local/share/locus. It
# does NOT touch the serving gateway's CONTROL CREDENTIAL either: the
# process that holds the operator identity in this deployment is the
# operator broker, which authorizes its peers by NUMERIC UID over a
# Unix socket and never handles a credential, so granting that
# credential to the operator account would widen a secret that no
# authority-plane component uses (and the broker's ProtectHome= would
# refuse the reach anyway). It does NOT remove or overwrite anything
# that already exists: the accounts are reconciled, the units are
# installed from the repo, and the identity drop-ins are written to
# their own drop-in directories.
#
# WHY THE ORDER IS WHAT IT IS
#
#   1. the accounts first, because every later step reads the REAL ids
#      from the account database instead of assuming them;
#   2. stage and verify the immutable release without activating it;
#   3. install only manifest-covered unit files, then provision isolated
#      state/runtime directories and identity drop-ins;
#   4. reload systemd definitions and run the read-only preflight.
#
# Usage:
#   ops/provision_stage2_authority.sh --dry-run    # print, change nothing
#   ops/provision_stage2_authority.sh              # provision (root)
#
# Run as root. The build of the sidecar executable needs a writable
# GOCACHE.

set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

DRY_RUN=0
DAEMON_USER=locus-concurrencyd
GATEWAY_USER=locus-gateway
OPERATOR_USER=locus-operator
GATEWAY_GROUP=locus-gateway
RUNTIME_DIR=/run/locus-concurrency
BROKER_RUNTIME_DIR=/run/locus-operator-broker
STATE_DIR=/var/lib/locus-concurrency
SIDE_CAR_UNIT=locus-concurrencyd.service
BROKER_UNIT=locus-operator-broker.service
UNIT_DIR=/etc/systemd/system
while [ $# -gt 0 ]; do
    case "$1" in
        --dry-run) DRY_RUN=1 ;;
        -h|--help)
            sed -n '2,50p' "$0"
            exit 0
            ;;
        *)
            echo "unknown argument: $1" >&2
            exit 2
            ;;
    esac
    shift
done

if [ "$DRY_RUN" -eq 0 ] && [ "$(id -u)" -ne 0 ]; then
    echo "provision_stage2_authority.sh must run as root" >&2
    echo "(a dry run changes nothing and needs no privilege)" >&2
    exit 1
fi

#: The build cache must be writable; the default location is not always.
: "${GOCACHE:=${TMPDIR:-/tmp}/locus-concurrencyd-gocache}"
export GOCACHE

say() {
    printf '\n=== %s ===\n' "$1"
}

note() {
    printf '    %s\n' "$1"
}

run() {
    printf '$ %s\n' "$*"
    if [ "$DRY_RUN" -eq 1 ]; then
        printf '    (dry run: not executed)\n'
        return 0
    fi
    "$@"
}

run_sh() {
    printf '$ %s\n' "$1"
    if [ "$DRY_RUN" -eq 1 ]; then
        printf '    (dry run: not executed)\n'
        return 0
    fi
    sh -c "$1"
}

# ---------------------------------------------------------------------------
# STEP 0 -- preconditions
# ---------------------------------------------------------------------------
say "STEP 0 -- preconditions"

if [ "$DRY_RUN" -eq 1 ]; then
    note "dry run: the checks below are reported, not enforced"
else
    if [ -n "$(cd "$ROOT" && git status --porcelain)" ]; then
        echo "the working tree is dirty; a release must be built from a" >&2
        echo "committed tree. Commit or stash first:" >&2
        echo "  cd $ROOT && git status --short" >&2
        exit 1
    fi
    note "the working tree is clean"
fi

# The socket paths must be free: a live listener there would be a
# SECOND authority at the same address.
for p in "$RUNTIME_DIR/concurrency.sock" "$RUNTIME_DIR/operator.sock" \
         "$BROKER_RUNTIME_DIR/broker.sock"; do
    if [ -e "$p" ]; then
        echo "$p already exists: something is already listening there" >&2
        exit 1
    fi
done
note "no socket path is occupied"

# ---------------------------------------------------------------------------
# STEP 1 -- the three service accounts and their groups
# ---------------------------------------------------------------------------
say "STEP 1 -- the sidecar, gateway and operator accounts"

# The accounts script is idempotent: it creates what is missing and
# reconciles the supplementary groups of what exists. The OPERATOR's
# membership in the gateway's group is what lets it TRAVERSE the
# runtime directory and reach the operator socket; membership grants
# REACHABILITY only, the numeric peer authorization grants AUTHORITY.
run "$ROOT/ops/provision_concurrencyd_accounts.sh"

# ---------------------------------------------------------------------------
# STEP 2 -- the deployed ids, read from the account database
# ---------------------------------------------------------------------------
say "STEP 2 -- the deployed ids"

DAEMON_UID=$(id -u "$DAEMON_USER")
GATEWAY_UID=$(id -u "$GATEWAY_USER")
OPERATOR_UID=$(id -u "$OPERATOR_USER")
SOCKET_GID=$(getent group "$GATEWAY_GROUP" | cut -d: -f3)
if [ -z "$SOCKET_GID" ]; then
    echo "the access group $GATEWAY_GROUP does not exist on this host" >&2
    exit 1
fi
note "daemon   $DAEMON_USER uid=$DAEMON_UID"
note "gateway  $GATEWAY_USER uid=$GATEWAY_UID"
note "operator $OPERATOR_USER uid=$OPERATOR_UID"
note "socket group $GATEWAY_GROUP gid=$SOCKET_GID"

if [ "$GATEWAY_UID" = "$OPERATOR_UID" ]; then
    echo "the worker and the operator share a uid: that is not a" >&2
    echo "separation" >&2
    exit 1
fi
if [ "$DAEMON_UID" = "$GATEWAY_UID" ] || \
   [ "$DAEMON_UID" = "$OPERATOR_UID" ]; then
    echo "the daemon shares a uid with another identity: that is not a" >&2
    echo "separation" >&2
    exit 1
fi
note "the three identities are distinct"

# ---------------------------------------------------------------------------
# STEP 3 -- stage release and install manifest-covered units, without activation
# ---------------------------------------------------------------------------
say "STEP 3 -- staged release and manifest-covered units"

# The release installer stages code and the sidecar executable under
# the content-addressed system release tree without touching `current`
# or /usr/local/bin/concurrencyd. Its unit-only mode verifies this exact
# release, installs only manifest-covered unit files, and refuses to
# replace different host unit definitions.
#
# The release location is not optional: a service account cannot
# traverse a private user's home directory, so a unit that ran out of
# one would look configured while nothing started.
#
# The legacy installer (ops/install_concurrencyd.sh) is NOT used here:
# it refuses to replace the release-managed link at
# /usr/local/bin/concurrencyd, and the release installer is what owns
# that path and both units.
STAGED_RELEASE_ROOT="/usr/local/share/locus/releases/<release-id>"
if [ "$DRY_RUN" -eq 1 ]; then
    printf '$ %s\n' "$ROOT/ops/install_locus_release.sh --stage-only --stage-prefix /usr/local/share/locus"
    note "(dry run: not executed)"
else
    _stage_output=$("$ROOT/ops/install_locus_release.sh" --stage-only \
        --stage-prefix /usr/local/share/locus)
    printf '%s\n' "$_stage_output"
    STAGED_RELEASE_ROOT=$(printf '%s\n' "$_stage_output" \
        | sed -n 's/^  staged:  //p' | tail -n 1)
    if [ -z "$STAGED_RELEASE_ROOT" ] || [ ! -d "$STAGED_RELEASE_ROOT" ]; then
        echo "the installer did not report a staged release directory" >&2
        exit 1
    fi
fi
run "$ROOT/ops/install_locus_release.sh" --install-staged-units \
    --release-root "$STAGED_RELEASE_ROOT"

# ---------------------------------------------------------------------------
# STEP 4 -- the per-service runtime directories and the private state
# ---------------------------------------------------------------------------
say "STEP 4 -- the runtime and state directories"

# Each service manages its OWN runtime directory: systemd recursively
# chowns a runtime directory to its unit's User=/Group=, so two units
# managing one directory under different users would fight over it
# and could leave the sidecar's sockets unreachable.
#
# The modes match what the units declare, so the directories are
# already what systemd would create:
#   /run/locus-concurrency       0750, group = the socket group
#   /run/locus-operator-broker   0750, group = the socket group
#   /var/lib/locus-concurrency   0700, owned by the daemon's uid
#
# The state directory is OWNER-ONLY: a ledger another identity could
# read or write is not a durable authority, and the daemon refuses to
# start on a group- or world-accessible one.
run install -d -m 0750 -o "$DAEMON_USER" -g "$GATEWAY_GROUP" "$RUNTIME_DIR"
run install -d -m 0750 -o "$OPERATOR_USER" -g "$GATEWAY_GROUP" \
    "$BROKER_RUNTIME_DIR"
run install -d -m 0700 -o "$DAEMON_USER" -g "$GATEWAY_GROUP" "$STATE_DIR"

# ---------------------------------------------------------------------------
# STEP 5 -- no authority service starts in this stage
# ---------------------------------------------------------------------------
say "STEP 5 -- no authority service starts in this stage"

# Stage 2 provisions configuration only. The fail-closed startup gate and
# first service start belong to isolated Stage 3 qualification. Even a
# start-then-stop gate is an actual service start, so this sequence does not
# invoke systemctl start or stop.
note "the Go authority and broker remain stopped"

# ---------------------------------------------------------------------------
# STEP 6 -- the four identity settings, as drop-ins
# ---------------------------------------------------------------------------
say "STEP 6 -- the identity drop-ins"

# The shipped units stay unchanged: the identities live in drop-ins,
# so a unit that is reinstalled from the repo still ships fail-closed.
#
#   LOCUS_SOCKET_GID                    the socket group (the gateway's)
#   LOCUS_WORKER_UIDS                   the gateway's uid (the worker)
#   LOCUS_OPERATOR_UIDS                 the operator's uid
#   LOCUS_OPERATOR_BROKER_ALLOWED_UIDS  the gateway's uid (the broker)
#
# The broker's socket is group-accessible, so its allow-list is what
# states WHO may invoke the broker's operator mutations. Without it
# "can connect" would silently mean "may drain the sidecar and replace
# the capacity policy".
write_dropin() {
    _path="$1"
    _contents="$2"
    if [ "$DRY_RUN" -eq 1 ]; then
        printf '$ install identity drop-in %s\n' "$_path"
        printf '%s\n' "$_contents"
        note "(dry run: not executed)"
        return 0
    fi
    _dir=$(dirname -- "$_path")
    _tmp=$(mktemp "$_dir/.identity.XXXXXX")
    printf '%s\n' "$_contents" > "$_tmp"
    if [ -e "$_path" ]; then
        if ! cmp -s "$_tmp" "$_path"; then
            rm -f "$_tmp"
            echo "$_path exists with different contents; refusing to overwrite" >&2
            exit 1
        fi
        rm -f "$_tmp"
        note "$_path already matches the intended identity policy"
    else
        install -m 0644 "$_tmp" "$_path"
        rm -f "$_tmp"
    fi
}

run "install" -d -m 0755 "$UNIT_DIR/$SIDE_CAR_UNIT.d"
write_dropin "$UNIT_DIR/$SIDE_CAR_UNIT.d/10-identity.conf" "[Service]
Environment=LOCUS_SOCKET_GID=$SOCKET_GID
Environment=LOCUS_WORKER_UIDS=$GATEWAY_UID
Environment=LOCUS_OPERATOR_UIDS=$OPERATOR_UID"
run "install" -d -m 0755 "$UNIT_DIR/$BROKER_UNIT.d"
write_dropin "$UNIT_DIR/$BROKER_UNIT.d/10-identity.conf" "[Service]
Environment=LOCUS_OPERATOR_BROKER_ALLOWED_UIDS=$GATEWAY_UID"

# The broker's ACCESS group ships empty and is resolved BY NAME at
# startup, so it is not pinned here: two places naming the same group
# are two places to disagree. A drop-in MAY override it with a numeric
# gid, and the deployment only needs that when the access group
# differs from $GATEWAY_GROUP.
note "the broker's access group is resolved by name (locus-gateway)"

# ---------------------------------------------------------------------------
# STEP 7 -- reload and the closing evidence
# ---------------------------------------------------------------------------
say "STEP 7 -- daemon-reload and the read-only preflight"

run systemctl daemon-reload
note "the units are NOT started here: Stage 3 owns the first start"

# The preflight is READ ONLY: it creates no account, writes no
# drop-in, starts no service and touches no file. It is the closing
# evidence of this stage.
run python3 "$ROOT/ops/check_go_service_identities.py" --allow-no-active-release

say "Stage 2 provisioning sequence complete"
note "the sidecar and the broker are installed and stopped;"
note "Stage 3 starts them under their own identities and qualifies"
note "them in isolation."
