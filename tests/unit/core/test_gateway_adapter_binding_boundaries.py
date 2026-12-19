"""The adapter binding has ONE owner: the shared selector.

``gateway/router/AGENTS.md`` states that the executable adapter is
resolved once per request by
``gateway/router/adapter_selection.py::select_adapter_for_target``, and
that "neither may reconstruct the provider/environment order on its own,
because those mappings can drift between validation and dispatch".

The batch native path did reconstruct it: it read
``generation.provider_adapters`` directly and, when the generation bound
nothing for the provider, fell back to the PROCESS-GLOBAL provider
registry. The global registry's adapter is not the deployment's binding,
so a batch job could execute against a provider the active generation
never bound -- while the request path, resolving through the shared
selector, refused the same provider. Two paths, two adapters, one
provider.

The rule these tests pin: the native batch path resolves its adapter
through the shared selector and nothing else.
"""

import unittest


class _StubCapabilities:
    """The minimum capability surface the native path consults."""

    def __init__(self, features):
        self.features = frozenset(features)

    def has_feature(self, name):
        return name in self.features


class _StubAdapter:
    """An adapter that declares exactly the features it is given."""

    def __init__(self, features=()):
        self._features = tuple(features)

    def capabilities(self):
        return _StubCapabilities(self._features)


class _BatchStub:
    """The batch mixin's native-executor decision, without the server."""

    def __init__(self):
        self.reached_service = []

    def _get_batch_service(self):
        self.reached_service.append("service")
        return None


def _generation(**kwargs):
    """A real RuntimeGeneration (the native path type-checks it)."""
    from gateway.batch.store import BatchExecutorAuthority
    from gateway.runtime.context import RuntimeGeneration
    kwargs.setdefault("batch_executor_authority", BatchExecutorAuthority(
        executor_id="executor-1", generation=1))
    return RuntimeGeneration(generation=1, config=None, **kwargs)


class NativeBatchAdapterBindingTests(unittest.TestCase):
    """The native batch path binds the deployment's adapter, not a global."""

    PROVIDER = "openai"

    def _resolve(self, generation):
        from gateway.runtime.handler_batch import GatewayBatchMixin
        stub = _BatchStub()
        try:
            result = GatewayBatchMixin._native_executor_for(
                stub, provider=self.PROVIDER, principal=None, environment="",
                generation=generation,
                policy={"native_providers": [self.PROVIDER]})
        except Exception:
            result = "raised"
        return stub, result

    def test_the_global_registry_declares_native_batch_for_openai(self):
        """The premise: a global adapter WOULD have satisfied the old path."""
        from gateway.providers import get as provider_get
        from gateway.providers.types import FEATURE_NATIVE_BATCH
        caps = provider_get(self.PROVIDER).capabilities()
        self.assertTrue(caps.has_feature(FEATURE_NATIVE_BATCH))

    def test_no_bound_adapter_fails_closed_even_with_a_global_one(self):
        """A provider the generation never bound must not be executed."""
        generation = _generation(provider_adapters={}, environment_adapters={},
                                 provider_adapter=None)
        stub, result = self._resolve(generation)
        self.assertEqual(
            result, None,
            "the native path used an adapter the generation never bound")
        self.assertEqual(
            stub.reached_service, [],
            "the native path built an executor without a bound adapter")

    def test_the_bound_adapter_is_the_one_that_decides(self):
        """The generation's own adapter answers the capability question."""
        from gateway.providers.types import FEATURE_NATIVE_BATCH
        generation = _generation(
            provider_adapters={
                self.PROVIDER: _StubAdapter([FEATURE_NATIVE_BATCH])},
            environment_adapters={}, provider_adapter=None)
        stub, _result = self._resolve(generation)
        self.assertEqual(
            stub.reached_service, ["service"],
            "the bound adapter was not consulted")

    def test_a_bound_adapter_without_native_batch_stays_off(self):
        """A bound adapter that cannot do native batch never dispatches."""
        generation = _generation(
            provider_adapters={self.PROVIDER: _StubAdapter([])},
            environment_adapters={}, provider_adapter=None)
        stub, result = self._resolve(generation)
        self.assertEqual(result, None)
        self.assertEqual(stub.reached_service, [])


if __name__ == "__main__":
    unittest.main()
