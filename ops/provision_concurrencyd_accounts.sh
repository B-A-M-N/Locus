#!/bin/sh
# Provision the service accounts used by the Go authority, gateway, dashboard
# and operator broker.
#
# The unit runs as a DEDICATED, non-root account and grants socket
# access to two SEPARATE identities:
#
#   locus-concurrencyd : owns the sidecar and its durable state
#   locus-gateway      : the gateway (a WORKER identity)
#   locus-operator     : the operator control plane (an OPERATOR identity)
#   locus-dashboard    : the isolated dashboard process and state owner
#
# The GROUPS carry the ACCESS policy; the NUMERIC peer authorization
# (--worker-uids / --operator-uids) carries the AUTHORITY policy.
#
# Why the operator account is in the gateway's group:
#
#   Both sockets live in the runtime directory, and the runtime
#   directory's group is the socket's group. A peer reaches a socket
#   by TRAVERSING its parent directory, so the operator account must be
#   able to traverse that directory to reach the operator socket at
#   all. Group membership grants REACHABILITY only: what a peer may DO
#   is decided by the numeric peer authorization, which keeps the
#   worker and operator roles separate.
#
# The locus-logs group is separate from the authority socket group. It gives
# the dashboard read-only access to sanitized gateway request logs without
# adding the dashboard to the worker socket's access group.
#
# Run as root. Idempotent: re-running creates only what is missing.

set -eu

GATEWAY_GROUP=locus-gateway
OPERATOR_GROUP=locus-operator
LOG_GROUP=locus-logs
DASHBOARD_GROUP=locus-dashboard
DAEMON_USER=locus-concurrencyd
DAEMON_GROUP=locus-concurrencyd

if [ "$(id -u)" -ne 0 ]; then
    echo "provision_concurrencyd_accounts.sh must run as root" >&2
    exit 1
fi

ensure_group() {
    if ! getent group "$1" >/dev/null 2>&1; then
        groupadd --system "$1"
        echo "created group $1"
    fi
}

ensure_user() {
    # ensure_user <user> <primary-group> <supplementary-groups>
    _u="$1"; _g="$2"; _s="$3"
    if ! id "$_u" >/dev/null 2>&1; then
        useradd --system --gid "$_g" --groups "$_s" \
            --home-dir /nonexistent --shell /usr/sbin/nologin "$_u"
        echo "created user $_u (primary $_g, supplementary $_s)"
    else
        # The supplementary groups must be correct even for an
        # existing account: the operator account's membership in the
        # gateway's group is what lets it reach the operator socket.
        _have=$(id -nG "$_u")
        for _g in $(echo "$_s" | tr ',' ' '); do
            case " $_have " in
                *" $_g "*) : ;;
                *) usermod -aG "$_g" "$_u"; echo "added $_u to group $_g" ;;
            esac
        done
    fi
}

ensure_group "$GATEWAY_GROUP"
ensure_group "$OPERATOR_GROUP"
ensure_group "$LOG_GROUP"
ensure_group "$DASHBOARD_GROUP"
ensure_group "$DAEMON_GROUP"

# The daemon owns the sidecar; it is a member of the gateway's group so
# it can set the socket's group and so the runtime directory (created
# with the unit's primary group) is traversable by the gateway.
ensure_user "$DAEMON_USER" "$DAEMON_GROUP" "$GATEWAY_GROUP"

# The gateway is a WORKER identity: it needs socket ACCESS (the
# gateway's group), and no operator authority.
ensure_user locus-gateway "$GATEWAY_GROUP" "$LOG_GROUP"

# The dashboard has a separate identity and state directory. Its only
# filesystem sharing with the gateway is the sanitized request-log group;
# the status credential is delivered separately through LoadCredential=.
ensure_user locus-dashboard "$DASHBOARD_GROUP" "$LOG_GROUP"

# The operator is an OPERATOR identity: it needs socket ACCESS (the
# gateway's group, so it can traverse the runtime directory and reach
# the operator socket) and membership in the operator group so the
# operator plane can be audited separately.
ensure_user locus-operator "$GATEWAY_GROUP" "$OPERATOR_GROUP"

echo
echo "accounts provisioned:"
for u in "$DAEMON_USER" locus-gateway locus-operator locus-dashboard; do
    printf '  %-20s uid=%s groups=%s\n' "$u" "$(id -u "$u")" "$(id -nG "$u")"
done
echo
echo "set the numeric identities in the unit drop-in:"
echo "  [Service]"
echo "  Environment=LOCUS_SOCKET_GID=$(getent group "$GATEWAY_GROUP" | cut -d: -f3)"
echo "  Environment=LOCUS_WORKER_UIDS=$(id -u locus-gateway)"
echo "  Environment=LOCUS_OPERATOR_UIDS=$(id -u locus-operator)"
