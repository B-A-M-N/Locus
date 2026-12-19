"""Application-key operator commands and interactive confirmation."""
from __future__ import annotations

from getpass import getpass
import json
import sys


def confirm_key_mutation(options, description: str) -> bool:
    """Require an interactive acknowledgement for CLI key mutations."""
    if getattr(options, "yes", False):
        return True
    if not sys.stdin.isatty():
        raise RuntimeError(
            f"{description} needs an interactive confirmation; rerun with "
            "--yes after reviewing the key and action.")
    answer = input(f"{description}? [y/N] ").strip().lower()
    if answer not in {"y", "yes"}:
        print("Key operation cancelled.")
        return False
    return True


def application_key_context(config_path, *, open_store=True):
    from gateway.config import ConfigFileError, GatewayConfig, build_config_from_file
    from gateway.credentials.client_api_keys import client_api_key_store

    try:
        config = (build_config_from_file(config_path) if config_path
                  else GatewayConfig.from_env())
    except ConfigFileError as exc:
        raise RuntimeError(str(exc)) from exc
    path = str(getattr(config, "client_key_store_path", "") or "")
    if not path:
        raise RuntimeError(
            "Application-key storage is not configured; set "
            "LOCUS_CLIENT_KEY_STORE or pass --config.")
    if not open_store:
        return config, None
    store = client_api_key_store(path)
    if store is None:
        raise RuntimeError("Locus application-key storage is unavailable.")
    return config, store


def run_application_key_command(options, *,
                                 context_factory=application_key_context,
                                 confirm_mutation=confirm_key_mutation,
                                 getpass_fn=getpass) -> int:
    from gateway.credentials.client_api_keys import (
        ClientAPIKeyStoreCommitUncertain,
    )
    from gateway.runtime.client_key_admin import (
        ClientKeyAdministrationService, CreateApplicationKey,
        RetireApplicationKeyRotation, RotateApplicationKey,
        RevokeApplicationKey,
    )

    creating = options.keys_action == "create"
    config, store = context_factory(
        options.config, open_store=not creating)
    keys = store.list_keys() if store is not None else ()
    if options.keys_action == "list":
        safe_keys = [key.public_dict() for key in keys]
        if options.json:
            print(json.dumps({"keys": safe_keys}, indent=2, sort_keys=True))
        else:
            if not safe_keys:
                print("No Locus application keys.")
            for key in safe_keys:
                status = "revoked" if key["revoked"] else "active"
                print(f"{key['name']} {key['key_id']} {status} "
                      f"family={key['key_family_id']}")
        return 0

    if options.keys_action == "migration-plan":
        from gateway.runtime.client_key_migration import build_client_migration_plan
        safe_keys = [key.public_dict() for key in keys]
        plan = build_client_migration_plan(config, existing_keys=safe_keys)
        if getattr(options, "json", False):
            print(json.dumps(plan, indent=2, sort_keys=True))
        else:
            print(
                f"identity_mode={plan.get('identity_mode')} "
                f"key_mode={plan.get('key_mode')} "
                f"applications={len(plan.get('applications') or ())}"
            )
            for app in plan.get("applications") or ():
                print(f"  {app['principal_id']}: state={app['migration_state']} keys={app['active_key_count']}")
        return 0

    service = ClientKeyAdministrationService(config, store)
    if options.keys_action == "rotation":
        from gateway.credentials.client_key_rotation_projection import (
            project_rotation_state,
        )
        candidate = next((key for key in keys
                          if key.key_id == options.rotation_id), None)
        if candidate is None or not candidate.predecessor_key_id:
            raise RuntimeError(
                "No staged rotation with that candidate key ID exists.")
        predecessor = next((key for key in keys
                            if key.key_id == candidate.predecessor_key_id), None)
        if predecessor is None:
            raise RuntimeError("The staged rotation predecessor is unavailable.")
        rotation = project_rotation_state(keys).get(candidate.key_id, {})
        state = rotation.get("cli_state", "unknown")
        actions = rotation.get("actions", {})
        if options.rotation_action == "status":
            print(json.dumps({
                "rotation_id": candidate.key_id,
                "predecessor_key_id": predecessor.key_id,
                "successor_key_id": candidate.key_id,
                "state": state,
            }, indent=2, sort_keys=True))
            return 0
        if options.rotation_action == "cancel":
            if not actions.get("cancel"):
                raise RuntimeError(
                    "Only an uncompleted staged rotation can be cancelled; "
                    "use keys revoke to revoke an active key explicitly.")
            if not confirm_mutation(
                    options, f"Cancel staged replacement {candidate.key_id}"):
                return 0
            key = service.revoke(RevokeApplicationKey(
                name=candidate.name, key_id=candidate.key_id))
            print(json.dumps({
                "rotation_id": candidate.key_id,
                "state": "cancelled" if key.revoked_by == "rotation_cancelled"
                         else "revoked",
                "key": key.public_dict(),
            }, indent=2, sort_keys=True))
            return 0
        if options.rotation_action == "commit":
            if not actions.get("commit"):
                raise RuntimeError(
                    "Only a live staged rotation can be committed after "
                    "successor proof.")
            if not confirm_mutation(
                    options,
                    f"Retire predecessor {predecessor.key_id} after successor proof"):
                return 0
            proof = getpass_fn("Verified staged successor key (hidden): ")
            try:
                try:
                    key = service.retire_rotation(RetireApplicationKeyRotation(
                        name=predecessor.name, key_id=predecessor.key_id,
                        successor_secret=proof,
                    ))
                    rotation_state = "committed"
                    durability_status = "durable"
                except ClientAPIKeyStoreCommitUncertain as exc:
                    # The mutation may be visible even though the store could
                    # not confirm its final durability boundary. Re-read and
                    # project state; never resubmit the proof or retirement.
                    try:
                        _observed_config, observed_store = context_factory(
                            options.config, open_store=True)
                        observed_keys = observed_store.list_keys()
                        observed = {item.key_id: item for item in observed_keys}
                        observed_candidate = observed.get(candidate.key_id)
                        observed_predecessor = observed.get(predecessor.key_id)
                        observed_rotation = project_rotation_state(
                            observed_keys).get(candidate.key_id, {})
                    except Exception:
                        raise RuntimeError(
                            "Rotation retirement outcome is uncertain; refresh "
                            f"rotation status for {candidate.key_id} before retrying.") from exc
                    confirmed = (
                        observed_candidate is not None
                        and observed_predecessor is not None
                        and observed_candidate.predecessor_key_id == predecessor.key_id
                        and observed_candidate.revoked_at is None
                        and observed_predecessor.revoked_by == "rotation"
                        and observed_predecessor.revoked_at is not None
                        and observed_rotation.get("cli_state") in {
                            "committed", "expired_after_commit"})
                    if not confirmed:
                        raise RuntimeError(
                            "Rotation retirement outcome is uncertain; refresh "
                            f"rotation status for {candidate.key_id} before retrying.") from exc
                    key = observed_predecessor
                    rotation_state = observed_rotation["cli_state"]
                    durability_status = "uncertain"
            finally:
                proof = ""
            print(json.dumps({
                "rotation_id": candidate.key_id,
                "state": rotation_state,
                "durability_status": durability_status,
                "key": key.public_dict(),
            }, indent=2, sort_keys=True))
            if durability_status == "uncertain":
                print("Retirement is visible, but store durability was not "
                      "confirmed; refresh rotation status before relying on "
                      "it or retrying.")
            return 0
        raise RuntimeError("Unsupported key-rotation action.")
    if options.keys_action == "create":
        environments = tuple(options.environments or
                             config.production_environments)
        command = CreateApplicationKey(
            name=options.name,
            environments=environments,
            principal_id=options.principal_id,
            applications=(tuple(options.applications)
                          if options.applications else None),
            allow_multiple=options.allow_multiple,
            models=tuple(options.models or ()),
            providers=tuple(options.providers or ()),
            accounts=tuple(options.accounts or ()),
        )
        prerequisites = service.plan_create(command)
        if not prerequisites["ready"]:
            print("Application-key prerequisites from this CLI configuration:")
            print(json.dumps(prerequisites, indent=2, sort_keys=True))
            raise RuntimeError(
                "Update the configured grants and quotas, publish/reload the "
                "gateway policy, then retry key issuance. This report does "
                "not publish policy changes.")
        preview = service.preview_create(command)
        print("Validated application-key policy:")
        print(json.dumps(preview, indent=2, sort_keys=True))
        if not options.yes:
            if not sys.stdin.isatty():
                raise RuntimeError(
                    "Key issuance needs an interactive confirmation; "
                    "rerun with --yes after reviewing the policy preview.")
            answer = input("Issue this application key? [y/N] ").strip().lower()
            if answer not in {"y", "yes"}:
                print("Key issuance cancelled.")
                return 0
        # Confirmation may wait while the operator edits policy. Reload the
        # configuration and repeat the read-only checks before opening the
        # verifier store; never issue against a snapshot older than the one
        # the operator reviewed.
        if store is None:
            fresh_config, _ = context_factory(
                options.config, open_store=False)
            fresh_service = ClientKeyAdministrationService(
                fresh_config, None)
            fresh_plan = fresh_service.plan_create(command)
            if not fresh_plan["ready"]:
                print("Application-key prerequisites changed while waiting:")
                print(json.dumps(fresh_plan, indent=2, sort_keys=True))
                raise RuntimeError(
                    "Update and publish the configured grants and quotas, "
                    "then retry key issuance.")
            fresh_preview = fresh_service.preview_create(command)
            if fresh_preview != preview:
                raise RuntimeError(
                    "Application-key policy changed after confirmation; "
                    "review a fresh preview and retry.")
            from gateway.credentials.client_api_keys import client_api_key_store
            fresh_store = client_api_key_store(
                fresh_config.client_key_store_path)
            if fresh_store is None:
                raise RuntimeError(
                    "Locus application-key storage is unavailable.")
            fresh_service = ClientKeyAdministrationService(
                fresh_config, fresh_store)
            config, store, service = fresh_config, fresh_store, fresh_service
        try:
            key, secret = service.create(command)
            durability_status = "durable"
        except ClientAPIKeyStoreCommitUncertain as exc:
            if exc.key is None or exc.secret is None:
                raise RuntimeError(
                    "Key-store durability is uncertain; refresh the key "
                    "inventory before retrying.") from exc
            key, secret = exc.key, exc.secret
            durability_status = "uncertain"
        print("Issued once; copy this secret into the client's protected store:")
        print(secret)
        print(json.dumps({"key": key.public_dict(),
                          "durability_status": durability_status},
                         indent=2, sort_keys=True))
        if durability_status == "uncertain":
            print("Store durability is uncertain; refresh the key inventory "
                  "before relying on or retrying this key.")
        return 0

    selected = next((key for key in keys if key.key_id == options.key_id), None)
    if selected is None:
        raise RuntimeError("No application key with that key ID exists.")
    if options.keys_action == "rotate":
        if not confirm_mutation(
                options,
                (f"Stage a replacement for {selected.key_id}"
                 if options.stage else
                 f"Rotate {selected.key_id} and retire its predecessor")):
            return 0
        try:
            key, secret = service.rotate(RotateApplicationKey(
                name=selected.name, key_id=selected.key_id,
                staged=options.stage,
            ))
            durability_status = "durable"
        except ClientAPIKeyStoreCommitUncertain as exc:
            if exc.key is None or exc.secret is None:
                raise RuntimeError(
                    "Key-store durability is uncertain; refresh the key "
                    "inventory before retrying.") from exc
            key, secret = exc.key, exc.secret
            durability_status = "uncertain"
        print("Issued once; copy this secret into the client's protected store:")
        print(secret)
        print(json.dumps({"key": key.public_dict(),
                          "durability_status": durability_status},
                         indent=2, sort_keys=True))
        if durability_status == "uncertain":
            print("Store durability is uncertain; refresh the key inventory "
                  "before relying on or retrying this key.")
        return 0
    if options.keys_action == "retire":
        if not confirm_mutation(
                options, f"Retire predecessor {selected.key_id}"):
            return 0
        proof = getpass_fn("Verified staged successor key (hidden): ")
        try:
            key = service.retire_rotation(RetireApplicationKeyRotation(
                name=selected.name, key_id=selected.key_id,
                successor_secret=proof,
            ))
        finally:
            proof = ""
        print(json.dumps({"key": key.public_dict()}, indent=2, sort_keys=True))
        return 0
    if options.keys_action == "revoke":
        if not confirm_mutation(
                options, f"Revoke application key {selected.key_id}"):
            return 0
        key = service.revoke(RevokeApplicationKey(
            name=selected.name, key_id=selected.key_id))
        print(json.dumps({"key": key.public_dict()}, indent=2, sort_keys=True))
        return 0
    raise RuntimeError("Unsupported application-key action.")
