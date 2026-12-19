#!/bin/sh
# Install the Locus service RELEASE into a location every service
# account can reach.
#
# WHY A RELEASE LOCATION
#
# The sidecar and the operator broker run under their own service
# accounts (locus-concurrencyd, locus-operator). A service account
# that runs out of a private user's home directory cannot reach its
# own code: the home directory is typically mode 0750 and owned by
# that user, so the account is not in the group that can TRAVERSE it.
# The unit then fails at startup with a permission error, and the
# deployment looks configured while nothing is running.
#
# So the code is installed under /usr/local/share/locus, which is
# world-readable and world-traversable. The release is owned by root
# and is NOT writable by any service account: a service identity must
# never be able to change the code it runs.
#
# WHY A VERSIONED RELEASE
#
# The active release must never be modified IN PLACE. Removing the
# installed code before the replacement is complete leaves the
# deployment broken if the copy fails, and it lets a running or
# restarting service observe missing or mixed-version code.
#
# So the installer:
#
#   1. STAGES a complete release in a fresh directory;
#   2. VERIFIES it against a manifest of its own digests -- including
#      the sidecar binary, so the installed executable is proven to be
#      the one the manifest names;
#   3. PUBLISHES it under a content-addressed release id, leaving
#      every PREVIOUS release intact;
#   4. ACTIVATES it through an ATOMIC symlink swap.
#
# The units run out of /usr/local/share/locus/current, which is a
# symlink to the active release. The swap is a rename(2), so the
# active release changes atomically: a service that starts during
# the install sees either the whole old release or the whole new one.
#
# WHAT IS INSTALLED
#
#   /usr/local/share/locus/releases/<id>/        a verified release
#   /usr/local/share/locus/current -> releases/<id>   the active release
#   /usr/local/bin/concurrencyd -> current/bin/concurrencyd   the sidecar
#   /etc/systemd/system/*.service          the units (with --unit)
#
# Usage:
#   ops/install_locus_release.sh                    # install the release
#   ops/install_locus_release.sh --unit             # also install the units
#   ops/install_locus_release.sh --binary PATH      # use a prebuilt binary
#   ops/install_locus_release.sh --stage-only       # stage and verify only
#   ops/install_locus_release.sh --stage-prefix DIR # where --stage-only puts it
#   ops/install_locus_release.sh --activate-existing RELEASE_ID
#
# THE SIDECAR BINARY IS PART OF THE RELEASE, ALWAYS.
#
# It is either built from this source tree, or supplied with
# --binary and covered by the release manifest. A release WITHOUT
# its executable is never activated: the source release and the
# deployed daemon would diverge, and the same source-derived release
# id would describe two different bundles -- one with the executable
# and one without.
#
# So there is deliberately no "--skip-go" activation mode. The sidecar
# executable is always part of the release, staged and verified with
# it.
#
# STAGING WITHOUT ACTIVATING
#
# --stage-only stages and VERIFIES the complete release -- the code,
# the sidecar executable, and the manifest that covers both -- under a
# prefix that nothing serves from, and then stops. It creates no
# active-release link, it does not touch the sidecar binary path, and
# it installs no unit. The deployment it describes is therefore
# unchanged when it returns, and a staged release can be inspected
# (and re-verified) before anyone decides to activate it.
#
# The staged prefix defaults to /usr/local/share/locus/staged and can
# be moved with --stage-prefix. It is deliberately NOT the active
# prefix: a staged release must never be reachable through `current`.
#
# Run as root. Idempotent: the same source installs the same release
# id, and an already-installed release is VERIFIED rather than rebuilt.

set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
PREFIX=/usr/local/share/locus
RELEASES="$PREFIX/releases"
CURRENT="$PREFIX/current"
BIN=/usr/local/bin/concurrencyd
UNIT_SRC_DIR="$ROOT/ops/systemd"
UNIT_DST_DIR=/etc/systemd/system
INSTALL_UNITS=0
INSTALL_STAGED_UNITS=0
RELEASE_ROOT=""
SUPPLIED_BINARY=""
ACTIVATE_EXISTING_ID=""
ACTIVATE_EXISTING_SET=0
#: Whether the release is only STAGED and verified, never activated.
STAGE_ONLY=0
#: The NON-ACTIVE prefix a staged release is published under.
STAGE_PREFIX=/usr/local/share/locus/staged
STAGE_PREFIX_SET=0
#: The preserved copy of a LEGACY executable, when one was found.
LEGACY_BACKUP=""

while [ $# -gt 0 ]; do
    case "$1" in
        --unit) INSTALL_UNITS=1; shift ;;
        --stage-only) STAGE_ONLY=1; shift ;;
        --install-staged-units) INSTALL_STAGED_UNITS=1; shift ;;
        --release-root)
            if [ $# -lt 2 ]; then
                echo "--release-root needs a path" >&2
                exit 2
            fi
            RELEASE_ROOT="$2"
            shift 2
            ;;
        --release-root=*) RELEASE_ROOT="${1#--release-root=}"; shift ;;
        --activate-existing)
            if [ $# -lt 2 ]; then
                echo "--activate-existing needs a release id" >&2
                exit 2
            fi
            ACTIVATE_EXISTING_ID="$2"
            ACTIVATE_EXISTING_SET=1
            shift 2
            ;;
        --activate-existing=*)
            ACTIVATE_EXISTING_ID="${1#--activate-existing=}"
            ACTIVATE_EXISTING_SET=1
            shift
            ;;
        --stage-prefix)
            if [ $# -lt 2 ]; then
                echo "--stage-prefix needs a path" >&2
                exit 2
            fi
            STAGE_PREFIX="$2"
            STAGE_PREFIX_SET=1
            shift 2
            ;;
        --stage-prefix=*)
            STAGE_PREFIX="${1#--stage-prefix=}"
            STAGE_PREFIX_SET=1
            shift
            ;;
        --binary)
            if [ $# -lt 2 ]; then
                echo "--binary needs a path" >&2
                exit 2
            fi
            SUPPLIED_BINARY="$2"
            shift 2
            ;;
        --binary=*)
            SUPPLIED_BINARY="${1#--binary=}"
            shift
            ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

if [ "$(id -u)" -ne 0 ]; then
    echo "install_locus_release.sh must run as root" >&2
    exit 1
fi

# A staging run installs nothing that the running deployment reads.
# Installing the units in the same run would be a live-deployment
# touch the operator did not ask for, so the two are refused together.
if [ "$STAGE_ONLY" -eq 1 ] && [ "$INSTALL_UNITS" -eq 1 ]; then
    echo "--stage-only installs no units; --unit cannot be combined" >&2
    exit 2
fi
if [ "$INSTALL_STAGED_UNITS" -eq 1 ]; then
    if [ "$STAGE_ONLY" -eq 1 ] || [ "$INSTALL_UNITS" -eq 1 ] || \
       [ -z "$RELEASE_ROOT" ] || [ -n "$SUPPLIED_BINARY" ]; then
        echo "--install-staged-units requires only --release-root PATH" >&2
        exit 2
    fi
fi
if [ "$INSTALL_STAGED_UNITS" -eq 0 ] && [ -n "$RELEASE_ROOT" ]; then
    echo "--release-root requires --install-staged-units" >&2
    exit 2
fi
if [ "$ACTIVATE_EXISTING_SET" -eq 1 ] && {
    [ "$STAGE_ONLY" -eq 1 ] || [ "$INSTALL_UNITS" -eq 1 ] ||
    [ "$INSTALL_STAGED_UNITS" -eq 1 ] || [ -n "$RELEASE_ROOT" ] ||
    [ -n "$SUPPLIED_BINARY" ] || [ "$STAGE_PREFIX_SET" -eq 1 ];
}; then
    echo "--activate-existing cannot be combined with staging, build, or unit options" >&2
    exit 2
fi

# The build cache must be writable; the default location is not always.
: "${GOCACHE:=${TMPDIR:-/tmp}/locus-concurrencyd-gocache}"
export GOCACHE

# ---- the installed file set ---------------------------------------------

# The ops scripts the units and the runbooks reference.
OPS_FILES="run_operator_broker.py install_concurrencyd.sh
provision_concurrencyd_accounts.sh install_locus_release.sh
make_release_manifest.py verify_release_manifest.py release_manifest_lib.py stage_release.py
GO_CONCURRENCY_AUTHORITY.md
systemd/locus-concurrencyd.service systemd/locus-operator-broker.service
browser_credential_bridge/background.js browser_credential_bridge/content.js
browser_credential_bridge/manifest.json"

# ---- digests --------------------------------------------------------------

# One "sha256  relative-path" line per file, sorted by path. The
# digest of these lines identifies the release's CONTENT.
manifest_lines() {
    _root="$1"
    find "$_root" -type f \
        ! -name 'release_manifest.json' \
        ! -path '*/__pycache__/*' \
        | LC_ALL=C sort \
        | while IFS= read -r f; do
            rel=${f#"$_root"/}
            sum=$(sha256sum "$f" | cut -d' ' -f1)
            printf '%s  %s\n' "$sum" "$rel"
        done
}

# The SOURCE digest: PROVENANCE, not the release identity.
#
# It covers the gateway package, the ops scripts, and the Go sources,
# so the manifest can record WHICH SOURCE produced the release. It is
# deliberately NOT the release id: the same source built with a
# different toolchain produces different executable bytes, and those
# are different bundles.
#
# THE RELEASE IDENTITY IS THE STAGED BUNDLE'S DIGEST. See
# bundle_digest() and the staging order in main.
source_digest() {
    {
        manifest_lines "$ROOT/gateway"
        for f in $OPS_FILES; do
            if [ -f "$ROOT/ops/$f" ]; then
                sum=$(sha256sum "$ROOT/ops/$f" | cut -d' ' -f1)
                printf '%s  ops/%s\n' "$sum" "$f"
            fi
        done
        if [ -d "$ROOT/concurrency" ]; then
            manifest_lines "$ROOT/concurrency" | sed 's#^#concurrency/#'
        fi
    } | sha256sum | cut -d' ' -f1
}

# The BUNDLE digest: the identity of the release.
#
# It is computed over the STAGED bundle, so it necessarily covers the
# actual executable bytes -- whether they were built here or supplied.
# Two different binaries staged against the same source therefore
# produce two different release ids, which is the point: the release
# id names a bundle, not a source tree.
bundle_digest() {
    manifest_lines "$1" | sha256sum | cut -d' ' -f1
}

# ---- verify --------------------------------------------------------------

# The release is verified against its OWN manifest. A release that
# does not match its manifest is never activated.
verify_release() {
    _dir="$1"
    _manifest="$_dir/release_manifest.json"
    if [ -L "$_dir" ] || [ -L "$_manifest" ]; then
        echo "release $_dir contains an unexpected symlink" >&2
        return 1
    fi
    if find "$_dir" -type l -print | grep . >/dev/null 2>&1; then
        echo "release $_dir contains an unexpected symlink" >&2
        return 1
    fi
    if [ ! -f "$_manifest" ]; then
        echo "release $_dir has no manifest" >&2
        return 1
    fi
    if ! python3 - "$_manifest" <<'PY'
import json
import re
import sys

try:
    with open(sys.argv[1], "r", encoding="utf-8") as stream:
        manifest = json.load(stream)
    if manifest.get("schema") != "locus-service-release":
        raise ValueError("wrong schema")
    if not re.fullmatch(r"[0-9a-f]{16}", str(manifest.get("release_id", ""))):
        raise ValueError("invalid release id")
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError("missing file inventory")
    paths = set()
    for entry in files:
        if not isinstance(entry, dict):
            raise ValueError("invalid file entry")
        path = entry.get("path")
        digest = entry.get("sha256")
        if (not isinstance(path, str) or path.startswith("/")
                or "\\" in path or any(part in ("", ".", "..")
                                        for part in path.split("/"))):
            raise ValueError("unsafe path")
        if path in paths:
            raise ValueError("duplicate path")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("invalid file digest")
        paths.add(path)
except Exception as exc:
    print("invalid release manifest: %s" % type(exc).__name__, file=sys.stderr)
    sys.exit(1)
PY
    then
        return 1
    fi
    # Every file the manifest names must be present with the recorded
    # digest.
    sed -n 's/.*"path": "\([^"]*\)", "sha256": "\([^"]*\)".*/\2  \1/p' \
        "$_manifest" \
        | while IFS= read -r entry; do
            _sum=${entry%% *}
            _rel=${entry#*  }
            if [ ! -f "$_dir/$_rel" ]; then
                echo "release $_dir is missing $_rel" >&2
                exit 1
            fi
            _actual=$(sha256sum "$_dir/$_rel" | cut -d' ' -f1)
            if [ "$_actual" != "$_sum" ]; then
                echo "release $_dir does not match its manifest: $_rel" >&2
                exit 1
            fi
        done
    # The manifest must also COVER the tree: an unlisted file would
    # be code the manifest does not vouch for.
    _listed=$(sed -n 's/.*"path": "\([^"]*\)", "sha256": "\([^"]*\)".*/\1/p' \
        "$_manifest" | LC_ALL=C sort)
    _actual_files=$(manifest_lines "$_dir" \
        | sed 's/^[0-9a-f]*  //' | LC_ALL=C sort)
    if [ "$_listed" != "$_actual_files" ]; then
        echo "release $_dir does not match its manifest: file set differs" >&2
        exit 1
    fi
    # THE CANDIDATE-TO-BINARY IDENTITY CHECK, UNCONDITIONAL.
    #
    # The sidecar binary must be present, executable, and the exact
    # executable the manifest names. A release without its executable
    # is never activated: the deployed daemon and the release it
    # belongs to would diverge.
    if [ ! -f "$_dir/bin/concurrencyd" ]; then
        echo "release $_dir has no sidecar binary" >&2
        exit 1
    fi
    if [ ! -x "$_dir/bin/concurrencyd" ]; then
        echo "release $_dir has no executable sidecar binary" >&2
        exit 1
    fi
    for _required in \
        ops/systemd/locus-concurrencyd.service \
        ops/systemd/locus-operator-broker.service \
        ops/run_operator_broker.py; do
        if [ ! -f "$_dir/$_required" ]; then
            echo "release $_dir is missing required service artifact $_required" >&2
            return 1
        fi
    done
    if find "$_dir" \( -type f -o -type d \) -perm /022 -print \
        | grep . >/dev/null 2>&1; then
        echo "release $_dir contains a group- or world-writable artifact" >&2
        return 1
    fi
    if ! find "$_dir" \( -type f -o -type d \) -print |
        while IFS= read -r _path; do
            if [ "$(stat -c %u "$_path" 2>/dev/null || echo unknown)" != 0 ]; then
                echo "release $_dir contains a non-root-owned path: $_path" >&2
                exit 1
            fi
        done; then
        return 1
    fi
    _bin_sum=$(sha256sum "$_dir/bin/concurrencyd" | cut -d' ' -f1)
    _bin_listed=$(sed -n 's/.*"path": "bin\/concurrencyd", "sha256": "\([^"]*\)".*/\1/p' \
        "$_manifest")
    if [ "$_bin_sum" != "$_bin_listed" ]; then
        echo "release $_dir binary does not match its manifest" >&2
        exit 1
    fi
    return 0
}

# ---- activation state ----------------------------------------------------
#
# The two activation paths are NOT jointly atomic. `current` selects the
# active release; the binary path is the fixed link the sidecar is
# started through.
#
# A MANAGED installation has ONE path to change: the binary link
# already resolves through `current`, so the single swap activates it.
# A FRESH or LEGACY installation has TWO: the swap, and the creation
# or replacement of the link. Two renames cannot be made jointly
# atomic, so the second path's failure is handled EXPLICITLY -- the
# recorded prior state of the first path is RESTORED, and the
# restoration is VERIFIED rather than assumed.
#
# Every operation that creates, replaces, or verifies an activation
# artifact is CHECKED. This function is invoked inside an `if`, and
# `set -e` is SUSPENDED for the body of a command in a condition
# context -- so an unchecked failure here would otherwise be reported
# as a successful activation.

#: Whether the active-release path existed before the activation.
PRIOR_CURRENT_PRESENT=0
#: The target the active-release symlink named before the activation.
PRIOR_CURRENT_TARGET=""
#: The binary path's prior state: absent, managed, or legacy.
PRIOR_BIN_KIND=absent

# Restore the recorded prior state of the ACTIVE RELEASE path.
#
# The restoration is VERIFIED: a restoration that reported success
# without checking would leave the deployment pointing at a release
# nobody installed.
restore_prior_current() {
    if [ "$PRIOR_CURRENT_PRESENT" -eq 1 ]; then
        _rt="$PREFIX/.current.restore.$$"
        rm -f "$_rt"
        if ! ln -s "$PRIOR_CURRENT_TARGET" "$_rt"; then
            echo "could not create the restoration link for $CURRENT" >&2
            return 1
        fi
        if ! mv -T "$_rt" "$CURRENT"; then
            rm -f "$_rt"
            echo "could not restore $CURRENT" >&2
            return 1
        fi
        _now=$(readlink "$CURRENT" 2>/dev/null || echo "")
        if [ "$_now" != "$PRIOR_CURRENT_TARGET" ]; then
            echo "$CURRENT was restored but does not name the prior release" >&2
            return 1
        fi
    else
        if [ -L "$CURRENT" ]; then
            if ! rm -f "$CURRENT"; then
                echo "could not remove the active-release link $CURRENT" >&2
                return 1
            fi
        fi
        if [ -e "$CURRENT" ] || [ -L "$CURRENT" ]; then
            echo "$CURRENT still exists after the restoration" >&2
            return 1
        fi
    fi
    return 0
}

# Restore the recorded prior state of the BINARY path.
#
# The legacy executable is restored from the PRESERVED, VERIFIED backup
# when the cutover replaced it: the backup is rollback material, and it
# is never deleted as part of error handling.
restore_prior_bin_state() {
    case "$PRIOR_BIN_KIND" in
        managed)
            if [ ! -L "$BIN" ] || \
               [ "$(readlink "$BIN" 2>/dev/null || echo "")" != "$CURRENT/bin/concurrencyd" ]; then
                _tb="$BIN.restore.$$"
                rm -f "$_tb"
                if ! ln -s "$CURRENT/bin/concurrencyd" "$_tb"; then
                    echo "could not create the restoration link for $BIN" >&2
                    return 1
                fi
                if ! mv -T "$_tb" "$BIN"; then
                    rm -f "$_tb"
                    echo "could not restore $BIN" >&2
                    return 1
                fi
            fi
            ;;
        legacy)
            if [ -L "$BIN" ] || [ ! -e "$BIN" ]; then
                if [ -z "$LEGACY_BACKUP" ] || [ ! -f "$LEGACY_BACKUP" ]; then
                    echo "the legacy executable at $BIN cannot be restored:" >&2
                    echo "the preserved copy is missing" >&2
                    return 1
                fi
                if ! cp -p "$LEGACY_BACKUP" "$BIN.restore.$$"; then
                    echo "could not restore the legacy executable at $BIN" >&2
                    return 1
                fi
                if ! mv -f "$BIN.restore.$$" "$BIN"; then
                    rm -f "$BIN.restore.$$"
                    echo "could not restore the legacy executable at $BIN" >&2
                    return 1
                fi
            fi
            ;;
        absent)
            if [ -e "$BIN" ] || [ -L "$BIN" ]; then
                if ! rm -f "$BIN"; then
                    echo "could not remove the sidecar link at $BIN" >&2
                    return 1
                fi
            fi
            ;;
    esac
    return 0
}

# Verify that the BINARY path matches its recorded prior state.
#
# The link replacement is a rename, so a failed rename leaves the path
# untouched. This VERIFIES that rather than assuming it: a path that
# changed unexpectedly is a partial activation, not a clean failure.
verify_prior_bin_state() {
    case "$PRIOR_BIN_KIND" in
        managed)
            if [ ! -L "$BIN" ]; then
                echo "$BIN is no longer the managed sidecar link" >&2
                return 1
            fi
            _t=$(readlink "$BIN" 2>/dev/null || echo "")
            if [ "$_t" != "$CURRENT/bin/concurrencyd" ]; then
                echo "$BIN no longer names the active release" >&2
                return 1
            fi
            ;;
        legacy)
            if [ -L "$BIN" ]; then
                echo "$BIN was replaced even though the cutover failed" >&2
                return 1
            fi
            if [ ! -e "$BIN" ]; then
                echo "$BIN disappeared even though the cutover failed" >&2
                return 1
            fi
            # The restored executable must be the PRESERVED one.
            if [ -n "$LEGACY_BACKUP" ] && [ -f "$LEGACY_BACKUP" ]; then
                if ! cmp -s "$BIN" "$LEGACY_BACKUP"; then
                    echo "$BIN does not match the preserved legacy copy" >&2
                    return 1
                fi
            fi
            ;;
        absent)
            if [ -e "$BIN" ] || [ -L "$BIN" ]; then
                echo "$BIN exists even though the cutover failed" >&2
                return 1
            fi
            ;;
    esac
    return 0
}

# Report a failed activation whose prior state could NOT be restored.
#
# The affected paths are NAMED, so the operator knows exactly what to
# repair. No previous release is deleted: the newly installed release
# and any preserved legacy executable remain intact, so the deployment
# can be repaired or rolled back by hand.
report_partial_activation() {
    echo "PARTIAL ACTIVATION: the release was not fully activated and" >&2
    echo "the previous state could not be restored." >&2
    echo "affected path: $CURRENT" >&2
    echo "affected path: $BIN" >&2
    echo "the installed release and any preserved legacy executable are" >&2
    echo "intact; no previous release was deleted." >&2
}

# ---- activate ------------------------------------------------------------
#
# The three installation shapes.
#
# MANAGED: the binary link already resolves through `current`, so the
#   previous release is complete and the link can be left alone. The
#   single `current` swap activates the new release, and the
#   executable follows it automatically.
#
# FRESH: there is no executable at the binary path at all. The link
#   is created once, pointing through `current`.
#
# LEGACY: there is a REAL EXECUTABLE at the fixed binary path -- an
#   installation made before the versioned release existed. Replacing
#   it with a symlink BEFORE the new release is active would leave a
#   DANGLING link if the install were interrupted, so the legacy
#   executable is PRESERVED until the new release is active, and the
#   replacement is an explicit cutover.
#
# The legacy executable is captured and VERIFIED before it is
# replaced, and it is kept under the release prefix so a rollback can
# restore it.
activate_release() {
    _id="$1"

    # ---- RECORD THE PRE-ACTIVATION STATE ----
    #
    # Both activation paths must be known before either changes: it is
    # what a failed cutover is restored to.
    PRIOR_CURRENT_PRESENT=0
    PRIOR_CURRENT_TARGET=""
    PRIOR_BIN_KIND=absent

    if [ -L "$CURRENT" ]; then
        PRIOR_CURRENT_TARGET=$(readlink "$CURRENT" 2>/dev/null || echo "")
        PRIOR_CURRENT_PRESENT=1
    elif [ -e "$CURRENT" ]; then
        echo "the active release path $CURRENT exists and is not a" >&2
        echo "symlink; refusing to replace a path this installer does" >&2
        echo "not own" >&2
        return 1
    fi

    if [ -L "$BIN" ]; then
        _bin_target=$(readlink "$BIN" 2>/dev/null || echo "")
        if [ "$_bin_target" = "$CURRENT/bin/concurrencyd" ]; then
            PRIOR_BIN_KIND=managed
        else
            # A symlink to something else: not ours. Refuse rather
            # than replace a path this installer does not own.
            echo "the binary path $BIN is a symlink to an unmanaged "
            echo "target; refusing to replace it" >&2
            return 1
        fi
    elif [ -e "$BIN" ]; then
        PRIOR_BIN_KIND=legacy
    fi

    # ---- LEGACY: PRESERVE THE EXECUTABLE BEFORE ANY SWITCH ----
    #
    # The copy is made BEFORE the cutover, so the legacy executable is
    # recoverable even if the cutover is interrupted. It is rollback
    # material and is never deleted as part of error handling.
    if [ "$PRIOR_BIN_KIND" = legacy ]; then
        _legacy="$RELEASES/legacy-concurrencyd.$$"
        if ! cp -p "$BIN" "$_legacy" 2>/dev/null; then
            echo "could not preserve the existing executable at $BIN; "
            echo "refusing an implicit legacy migration" >&2
            return 1
        fi
        if ! chmod 0755 "$_legacy"; then
            echo "could not make the preserved legacy executable usable" >&2
            rm -f "$_legacy"
            return 1
        fi
        echo "preserved the legacy executable at $_legacy"
        LEGACY_BACKUP="$_legacy"
    fi

    # ---- STEP 1: THE `current` SWAP ----
    #
    # The single swap that activates the release. Each operation is
    # CHECKED: this function runs inside an `if`, so `set -e` cannot
    # carry a failure out of it.
    _tmp_current="$PREFIX/.current.$$"
    rm -f "$_tmp_current"
    if ! ln -s "releases/$_id" "$_tmp_current"; then
        echo "could not create the active-release link for release $_id" >&2
        return 1
    fi
    if ! mv -T "$_tmp_current" "$CURRENT"; then
        echo "could not activate release $_id: the rename onto $CURRENT" >&2
        echo "failed" >&2
        rm -f "$_tmp_current"
        return 1
    fi
    _active=$(readlink "$CURRENT" 2>/dev/null || echo "")
    if [ "$_active" != "releases/$_id" ]; then
        echo "the active release link does not name release $_id" >&2
        if ! restore_prior_current; then
            report_partial_activation
            return 3
        fi
        return 1
    fi

    # ---- VERIFY THE ACTIVATED RELEASE ----
    #
    # The activation is only real when the release it names carries an
    # executable the sidecar can run. This is checked BEFORE the binary
    # path changes, so a failure here leaves the binary path untouched
    # and the restoration is a single path.
    if [ ! -x "$CURRENT/bin/concurrencyd" ]; then
        echo "the active release has no executable sidecar binary" >&2
        if ! restore_prior_current; then
            report_partial_activation
            return 3
        fi
        return 1
    fi

    # ---- STEP 2: THE PERMANENT BINARY LINK ----
    #
    # MANAGED: the link already resolves through `current`, so the
    # swap above activated it and there is nothing to change.
    #
    # FRESH and LEGACY: the link must be CREATED or REPLACED, and that
    # is a SECOND path. Its failure restores the recorded prior state
    # of the first path.
    if [ "$PRIOR_BIN_KIND" != managed ]; then
        _tmp_bin="$BIN.new.$$"
        rm -f "$_tmp_bin"
        if ! ln -s "$CURRENT/bin/concurrencyd" "$_tmp_bin"; then
            echo "could not create the sidecar link at $BIN" >&2
            rm -f "$_tmp_bin"
            if ! restore_prior_current; then
                report_partial_activation
                return 3
            fi
            if ! verify_prior_bin_state; then
                report_partial_activation
                return 3
            fi
            return 1
        fi
        if ! mv -T "$_tmp_bin" "$BIN"; then
            echo "could not install the sidecar link at $BIN" >&2
            rm -f "$_tmp_bin"
            if ! restore_prior_current; then
                report_partial_activation
                return 3
            fi
            if ! verify_prior_bin_state; then
                report_partial_activation
                return 3
            fi
            return 1
        fi
        _bin_now=$(readlink "$BIN" 2>/dev/null || echo "")
        if [ "$_bin_now" != "$CURRENT/bin/concurrencyd" ]; then
            echo "the sidecar link at $BIN does not name the active" >&2
            echo "release" >&2
            if ! restore_prior_bin_state; then
                report_partial_activation
                return 3
            fi
            if ! restore_prior_current; then
                report_partial_activation
                return 3
            fi
            if ! verify_prior_bin_state; then
                report_partial_activation
                return 3
            fi
            return 1
        fi
    fi

    # ---- VERIFY THE ACTIVATED ARTEFACTS ----
    #
    # Both paths are checked to name the active release, and the fixed
    # path must resolve to an executable.
    if [ ! -L "$BIN" ] || \
       [ "$(readlink "$BIN" 2>/dev/null || echo "")" != "$CURRENT/bin/concurrencyd" ]; then
        echo "the sidecar link at $BIN does not name the active release" >&2
        if ! restore_prior_bin_state; then
            report_partial_activation
            return 3
        fi
        if ! restore_prior_current; then
            report_partial_activation
            return 3
        fi
        if ! verify_prior_bin_state; then
            report_partial_activation
            return 3
        fi
        return 1
    fi
    if [ ! -x "$BIN" ]; then
        echo "the installed sidecar link does not resolve to an" >&2
        echo "executable" >&2
        if ! restore_prior_bin_state; then
            report_partial_activation
            return 3
        fi
        if ! restore_prior_current; then
            report_partial_activation
            return 3
        fi
        if ! verify_prior_bin_state; then
            report_partial_activation
            return 3
        fi
        return 1
    fi

    return 0
}

# ---- units ---------------------------------------------------------------

install_units() {
    if [ "$INSTALL_UNITS" -eq 1 ]; then
        for u in locus-concurrencyd.service locus-operator-broker.service; do
            if [ -f "$UNIT_SRC_DIR/$u" ]; then
                install -m 0644 "$UNIT_SRC_DIR/$u" "$UNIT_DST_DIR/$u"
                echo "installed $UNIT_DST_DIR/$u"
            fi
        done
        systemctl daemon-reload
        echo
        echo "The units ship with their identities UNSET and fail closed."
        echo "Set them in a drop-in before starting:"
        echo "  systemctl edit locus-concurrencyd"
        echo "  [Service]"
        echo "  Environment=LOCUS_SOCKET_GID=<locus-gateway gid>"
        echo "  Environment=LOCUS_WORKER_UIDS=<locus-gateway uid>"
        echo "  Environment=LOCUS_OPERATOR_UIDS=<locus-operator uid>"
        echo "  systemctl edit locus-operator-broker"
        echo "  [Service]"
        echo "  Environment=LOCUS_OPERATOR_BROKER_ALLOWED_UIDS=<locus-gateway uid>"
        echo
        echo "The broker's access group ships EMPTY and is resolved by"
        echo "name at startup. Override it only if the deployment needs"
        echo "a different group:"
        echo "  Environment=LOCUS_OPERATOR_BROKER_GROUP=<numeric gid>"
        echo
        echo "The accounts must exist first:"
        echo "  ops/provision_concurrencyd_accounts.sh"
    fi
}

# Install only unit files that are already covered by the verified,
# content-addressed bundle. This path never activates a release and
# refuses to replace a different unit already owned by the host.
install_staged_units() {
    verify_release "$RELEASE_ROOT"
    for u in locus-concurrencyd.service locus-operator-broker.service; do
        src="$RELEASE_ROOT/ops/systemd/$u"
        dst="$UNIT_DST_DIR/$u"
        if [ ! -f "$src" ]; then
            echo "verified release is missing ops/systemd/$u" >&2
            return 1
        fi
        if [ -e "$dst" ] && ! cmp -s "$src" "$dst"; then
            echo "$dst exists with different contents; refusing to replace it" >&2
            return 1
        fi
    done
    install -d -m 0755 "$UNIT_DST_DIR"
    for u in locus-concurrencyd.service locus-operator-broker.service; do
        src="$RELEASE_ROOT/ops/systemd/$u"
        dst="$UNIT_DST_DIR/$u"
        if [ ! -e "$dst" ]; then
            install -m 0644 "$src" "$dst"
            echo "installed $dst from verified release"
        else
            echo "$dst already matches verified release"
        fi
    done
    echo "unit files installed; reload systemd after related drop-ins are ready"
}

# ---- main ----------------------------------------------------------------

if [ "$ACTIVATE_EXISTING_SET" -eq 1 ]; then
    case "$ACTIVATE_EXISTING_ID" in
        *[!0-9a-f]*|"")
            echo "--activate-existing requires a 16-character lowercase hex release id" >&2
            exit 2
            ;;
    esac
    if [ "${#ACTIVATE_EXISTING_ID}" -ne 16 ]; then
        echo "--activate-existing requires a 16-character lowercase hex release id" >&2
        exit 2
    fi
    EXISTING_RELEASE="$RELEASES/$ACTIVATE_EXISTING_ID"
    if [ -L "$PREFIX" ] || [ -L "$RELEASES" ]; then
        echo "the release prefix contains an unexpected symlink" >&2
        exit 1
    fi
    if [ -L "$EXISTING_RELEASE" ] || [ ! -d "$EXISTING_RELEASE" ]; then
        echo "the requested release is not installed: $ACTIVATE_EXISTING_ID" >&2
        exit 1
    fi
    verify_release "$EXISTING_RELEASE"
    EXISTING_ID=$(bundle_digest "$EXISTING_RELEASE" | cut -c1-16)
    MANIFEST_ID=$(sed -n 's/^[[:space:]]*"release_id": "\([0-9a-f]*\)".*/\1/p' \
        "$EXISTING_RELEASE/release_manifest.json")
    if [ "$EXISTING_ID" != "$ACTIVATE_EXISTING_ID" ] ||
       [ "$MANIFEST_ID" != "$ACTIVATE_EXISTING_ID" ]; then
        echo "the installed release does not match the requested content identity" >&2
        exit 1
    fi
    echo "verified existing release identity: $ACTIVATE_EXISTING_ID"
    _activate_status=0
    activate_release "$ACTIVATE_EXISTING_ID" || _activate_status=$?
    if [ "$_activate_status" -ne 0 ]; then
        echo "the existing release was not fully activated" >&2
        exit "$_activate_status"
    fi
    echo "active release: $ACTIVATE_EXISTING_ID"
    exit 0
fi

if [ "$INSTALL_STAGED_UNITS" -eq 1 ]; then
    if [ ! -d "$RELEASE_ROOT" ]; then
        echo "release root does not exist: $RELEASE_ROOT" >&2
        exit 1
    fi
    install_staged_units
    exit 0
fi

SOURCE_DIGEST=$(source_digest)

if [ "$STAGE_ONLY" -eq 1 ]; then
    # The staging run touches the NON-ACTIVE prefix only. The active
    # prefix is not created and not written to, so a staged release is
    # never reachable through `current`.
    STAGE_RELEASES="$STAGE_PREFIX/releases"
    install -d -m 0755 "$STAGE_PREFIX"
    install -d -m 0755 "$STAGE_RELEASES"
    STAGING="$STAGE_RELEASES/.staging.$$"
else
    install -d -m 0755 "$PREFIX"
    install -d -m 0755 "$RELEASES"
    STAGE_RELEASES="$RELEASES"
    STAGING="$RELEASES/.staging.$$"
fi
rm -rf "$STAGING"
trap 'rm -rf "$STAGING"' EXIT INT TERM
install -d -m 0755 "$STAGING"

echo "staging the release candidate..."
cp -R "$ROOT/gateway" "$STAGING/gateway"
find "$STAGING/gateway" -type d -name __pycache__ -prune \
    -exec rm -rf {} + 2>/dev/null || true
install -d -m 0755 "$STAGING/ops"
for f in $OPS_FILES; do
    if [ -f "$ROOT/ops/$f" ]; then
        install -d -m 0755 "$(dirname -- "$STAGING/ops/$f")"
        case "$f" in
            *.md|*.service) install -m 0644 "$ROOT/ops/$f" "$STAGING/ops/$f" ;;
            *) install -m 0755 "$ROOT/ops/$f" "$STAGING/ops/$f" ;;
        esac
    fi
done

# The sidecar binary is part of the release, so it is staged with the
# code and swapped with it. There is no mode that stages the release
# WITHOUT it.
install -d -m 0755 "$STAGING/bin"
if [ -n "$SUPPLIED_BINARY" ]; then
    # A SUPPLIED binary is used as-is and is covered by the release
    # manifest, so its identity is part of the release id.
    if [ ! -f "$SUPPLIED_BINARY" ]; then
        echo "the supplied binary does not exist: $SUPPLIED_BINARY" >&2
        exit 1
    fi
    echo "staging the supplied sidecar binary..."
    install -m 0755 "$SUPPLIED_BINARY" "$STAGING/bin/concurrencyd"
else
    echo "building concurrencyd..."
    ( cd "$ROOT/concurrency" && go build -trimpath \
        -o "$STAGING/bin/concurrencyd" ./cmd/concurrencyd )
    chmod 0755 "$STAGING/bin/concurrencyd"
fi

# ---- the release identity ----------------------------------------------
#
# The identity is the STAGED BUNDLE's digest, computed AFTER the
# executable is in place. It therefore covers the actual binary
# bytes, whether they were built here or supplied. Two different
# binaries staged against the same source are two different
# releases.
RELEASE_ID=$(printf '%s' "$(bundle_digest "$STAGING")" | cut -c1-16)
TARGET="$STAGE_RELEASES/$RELEASE_ID"
echo "release id: $RELEASE_ID"

# An already-installed release with THIS identity is verified rather
# than rebuilt: the identity names the exact bundle, so there is
# nothing to replace.
if [ -d "$TARGET" ] && [ -f "$TARGET/release_manifest.json" ]; then
    echo "release $RELEASE_ID is already installed; verifying it"
    verify_release "$TARGET"
    rm -rf "$STAGING"
    trap - EXIT INT TERM
    if [ "$STAGE_ONLY" -eq 1 ]; then
        echo "staged release: $RELEASE_ID"
        echo "  staged:  $TARGET"
        echo "  active:  unchanged; nothing was activated"
        exit 0
    fi
    # The status is captured EXPLICITLY. `activate_release` runs inside
    # a command condition, so `set -e` cannot carry its failure out,
    # and `if !` would lose the exit code.
    _activate_status=0
    activate_release "$RELEASE_ID" || _activate_status=$?
    if [ "$_activate_status" -ne 0 ]; then
        if [ "$_activate_status" -eq 3 ]; then
            echo "the release was published but the activation is PARTIAL:" >&2
            echo "the previous state could not be restored. The affected" >&2
            echo "paths are named above." >&2
            exit 3
        fi
        echo "the release was not activated; the previous installation"
        echo "is unchanged and remains in effect"
        exit 1
    fi
    install_units
    echo "active release: $RELEASE_ID"
    exit 0
fi

# ---- the manifest --------------------------------------------------------

MANIFEST="$STAGING/release_manifest.json"
{
    printf '{\n'
    printf '  "schema": "locus-service-release",\n'
    printf '  "release_id": "%s",\n' "$RELEASE_ID"
    printf '  "source_digest": "%s",\n' "$SOURCE_DIGEST"
    printf '  "files": [\n'
    first=1
    while IFS= read -r line; do
        sum=${line%% *}
        rel=${line#*  }
        if [ "$first" -eq 1 ]; then first=0; else printf ',\n'; fi
        printf '    {"path": "%s", "sha256": "%s"}' "$rel" "$sum"
    done <<EOF
$(manifest_lines "$STAGING")
EOF
    printf '\n  ]\n'
    printf '}\n'
} > "$MANIFEST"

echo "verifying release $RELEASE_ID..."
# Root owns the release; a service account may READ it but never
# change it.
chown -R root:root "$STAGING"
chmod -R go-w "$STAGING"
verify_release "$STAGING"

# ---- publish -------------------------------------------------------------

# The staged release moves into place under its content-addressed id.
# The move is a rename within one filesystem, so the release appears
# complete or not at all -- and the PREVIOUS release is untouched.
mv -T "$STAGING" "$TARGET"
trap - EXIT INT TERM

if [ "$STAGE_ONLY" -eq 1 ]; then
    # STAGED AND VERIFIED, NOT ACTIVATED. The release is published
    # under the non-active prefix; the active release, the sidecar
    # binary path, and the units are NOT touched, so the running
    # deployment is exactly what it was before this run.
    echo
    echo "staged release $RELEASE_ID (not activated)"
    echo "  staged:  $TARGET"
    echo "  active:  unchanged; $CURRENT and $BIN were not touched"
    exit 0
fi

echo "activating release $RELEASE_ID..."
# The status is captured EXPLICITLY. `activate_release` runs inside a
# command condition, so `set -e` cannot carry its failure out, and
# `if !` would lose the exit code.
_activate_status=0
activate_release "$RELEASE_ID" || _activate_status=$?
if [ "$_activate_status" -ne 0 ]; then
    if [ "$_activate_status" -eq 3 ]; then
        echo "the release was published but the activation is PARTIAL:" >&2
        echo "the previous state could not be restored. The affected" >&2
        echo "paths are named above." >&2
        exit 3
    fi
    echo "the release was published but NOT activated; the previous"
    echo "installation is unchanged and remains in effect"
    exit 1
fi
if [ -n "$LEGACY_BACKUP" ]; then
    echo "the legacy executable is preserved at $LEGACY_BACKUP"
fi

install_units

echo
echo "installed release $RELEASE_ID"
echo "  release:  $TARGET"
echo "  active:   $CURRENT"
echo "previous releases are preserved under $RELEASES"
