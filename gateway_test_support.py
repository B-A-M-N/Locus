"""Shared process-global HTTP handler wiring for gateway integration tests.

The in-process gateway tests share one ``GatewayHandler`` class, so every
fixture must snapshot and restore its class attributes and bind caller
authentication from the fixture's configuration in the same way.
"""

from __future__ import annotations


_HANDLER_ATTRIBUTES = (
    "admission_controller", "admission_controllers", "config",
    "environments", "environment_adapters", "log_file_handle",
    "log_degraded", "log_failure_reported",
    "principal_resolver", "credential_manager", "model_router",
    "provider_adapter", "adapter_terminal_detection", "lifecycle_v2",
    "config_manager", "operational_audit_log", "operational_views",
    "health_service", "runtime", "accounting_service", "uncertain_attempts",
)


def bind_gateway_handler(handler_class, *, config, controllers, log_file,
                         manager=None, router=None, adapter=None,
                         terminal_detection=False, config_manager=None,
                         audit_log=None, operational_views=None,
                         health_service=None, environment_adapters=None):
    """Install isolated authenticated request wiring and return prior state."""
    from gateway.security import PrincipalResolver

    saved = {name: getattr(handler_class, name, None)
             for name in _HANDLER_ATTRIBUTES}
    environments = {
        name: controller.route.upstream_root
        for name, controller in controllers.items()
    }
    handler_class.config = config
    handler_class.admission_controllers = controllers
    handler_class.admission_controller = controllers.get(config.provider_id)
    if handler_class.admission_controller is None and controllers:
        handler_class.admission_controller = next(iter(controllers.values()))
    handler_class.environments = environments
    handler_class.environment_adapters = dict(environment_adapters or {})
    handler_class.principal_resolver = PrincipalResolver(
        permissions_by_client=config.client_permissions,
        quotas_by_client=config.client_quotas,
    )
    handler_class.log_file_handle = log_file
    handler_class.credential_manager = manager
    handler_class.model_router = router
    handler_class.provider_adapter = adapter
    handler_class.adapter_terminal_detection = bool(terminal_detection)
    handler_class.lifecycle_v2 = False
    handler_class.config_manager = config_manager
    handler_class.operational_audit_log = audit_log
    handler_class.operational_views = operational_views
    handler_class.health_service = health_service
    handler_class.runtime = None
    handler_class.accounting_service = None
    handler_class.uncertain_attempts = None
    return saved


def restore_gateway_handler(handler_class, saved):
    """Restore handler class state captured by ``bind_gateway_handler``."""
    for name, value in saved.items():
        setattr(handler_class, name, value)
