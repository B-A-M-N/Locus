"""The operator UI front end is one acyclic ES module graph.

The dashboard split moved every panel out of the single dashboard script.
These cases pin the shape of that graph so a later edit cannot quietly
reintroduce a cycle, an unresolved import, or a second state owner.
"""
import re
import shutil
import subprocess
import unittest
from pathlib import Path

GATEWAY = Path(__file__).resolve().parents[3] / "gateway"
MODULES = GATEWAY / "dashboard_modules"
ENTRY = GATEWAY / "dashboard.js"
PANEL_MODULES = (
    "state", "api", "live", "overview", "providers", "requests",
    "capacity", "settings", "credentials", "opencode_console",
    "diagnostics", "batches",
)

IMPORT_RE = re.compile(
    r"^import\s*\{([^}]*)\}\s*from\s*\"(\./[^\"]+)\"\s*;", re.MULTILINE)
EXPORT_RE = re.compile(
    r"^export\s+(?:async\s+)?function\s+([A-Za-z_$][\w$]*)", re.MULTILINE)
EXPORT_CONST_RE = re.compile(
    r"^export\s+(?:const|let|var)\s+([A-Za-z_$][\w$]*)", re.MULTILINE)
STATE_DECL_RE = re.compile(
    r"^(?:export\s+)?(?:const|let|var)\s+state\s*=", re.MULTILINE)


def _module_files():
    return sorted(MODULES.glob("*.js"))


def _imports(path):
    """Return {imported name: source file} for one module."""
    source = path.read_text(encoding="utf-8")
    found = {}
    for names, target in IMPORT_RE.findall(source):
        for name in names.split(","):
            name = name.strip()
            if not name:
                continue
            found[name.split(" as ")[0].strip()] = target
    return found


def _exports(path):
    source = path.read_text(encoding="utf-8")
    return set(EXPORT_RE.findall(source)) | set(EXPORT_CONST_RE.findall(source))


class DashboardModuleGraphTests(unittest.TestCase):
    def test_every_panel_module_is_shipped(self):
        for name in PANEL_MODULES:
            self.assertTrue((MODULES / f"{name}.js").is_file(),
                            f"missing dashboard module: {name}")

    def test_entry_reaches_every_panel_module(self):
        reachable = set()
        pending = [ENTRY.resolve()]
        while pending:
            path = pending.pop()
            if path in reachable:
                continue
            reachable.add(path)
            for target in _imports(path).values():
                pending.append((path.parent / target).resolve())
        for name in PANEL_MODULES:
            self.assertIn((MODULES / f"{name}.js").resolve(), reachable,
                          f"the dashboard entry does not reach {name}.js")

    def test_every_import_resolves_to_a_real_export(self):
        files = [ENTRY] + _module_files()
        for path in files:
            for name, target in _imports(path).items():
                target_path = (path.parent / target).resolve()
                self.assertTrue(target_path.is_file(),
                                f"{path.name} imports a missing file: {target}")
                self.assertIn(name, _exports(target_path),
                              f"{path.name} imports {name} from {target}, "
                              "which does not export it")

    def test_module_graph_is_acyclic(self):
        files = [ENTRY] + _module_files()
        edges = {}
        for path in files:
            targets = set()
            for target in _imports(path).values():
                targets.add((path.parent / target).resolve())
            edges[path.resolve()] = targets
        # No module imports the composition root.
        for path in files:
            self.assertNotIn(ENTRY.resolve(), edges[path.resolve()],
                             f"{path.name} imports the composition root")

        visiting, done = set(), set()

        def visit(node):
            self.assertNotIn(node, visiting,
                             "the dashboard module graph has a cycle")
            if node in done:
                return
            visiting.add(node)
            for dependency in edges.get(node, ()):
                visit(dependency)
            visiting.discard(node)
            done.add(node)

        for path in files:
            visit(path.resolve())

    def test_shared_state_object_has_one_owner(self):
        owners = [path for path in _module_files()
                  if STATE_DECL_RE.search(path.read_text(encoding="utf-8"))]
        self.assertEqual([path.name for path in owners], ["state.js"])

    def test_request_detail_displays_authenticated_application_key_version(self):
        source = (MODULES / "requests.js").read_text(encoding="utf-8")
        self.assertIn('["Application key version", request.client_key_id', source)
        self.assertIn('"not an application-key request"', source)

    def test_client_key_rows_show_success_evidence_or_explicit_unknown(self):
        source = (MODULES / "credentials.js").read_text(encoding="utf-8")
        self.assertIn('key.last_successful_use || { state: "unknown" }', source)
        self.assertIn(': "Unknown");', source)

    def test_managed_key_rows_use_provider_account_capability_inventory(self):
        source = (MODULES / "credentials.js").read_text(encoding="utf-8")
        self.assertIn("result.credential_capability_inventory", source)
        self.assertIn("export function credentialCapabilityText", source)
        self.assertIn('cell(row, "no managed key")', source)
        for capability in (
                'supported("validate")', 'supported("activate")',
                'supported("drain")', 'supported("revoke_locally")',
                'supported("revoke_upstream")', 'supported("reconcile")'):
            self.assertIn(capability, source)

    def test_provider_limit_editor_offers_configured_unset_providers(self):
        source = (MODULES / "settings.js").read_text(encoding="utf-8")
        self.assertIn("configuredProviderLimitNames", source)
        self.assertIn("settings.environment_providers", source)
        self.assertIn("settings.declared_providers", source)
        self.assertIn("settings.declared_models", source)
        self.assertIn('Object.hasOwn(limits || {}, name) ? limits[name] : 0', source)
        self.assertIn("generation-checked publication", source)

    def test_policy_editor_does_not_serialize_catalog_record_tables(self):
        source = (MODULES / "settings.js").read_text(encoding="utf-8")
        self.assertNotIn('["declared_models"', source)
        self.assertNotIn('["declared_providers"', source)
        self.assertNotIn('["declared_accounts"', source)
        self.assertIn(
            "Executable provider, account, and model catalogs are managed",
            source)

    def test_modules_are_valid_es_modules(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node is not available")
        # The dashboard sources use optional chaining and nullish
        # coalescing, which the repository targets at the CI node line
        # (node 22 in ci.yml). A node older than 14 cannot even PARSE that
        # syntax, so running the check there reports a false syntax
        # failure; skip it rather than fail on an unsupported interpreter.
        required = (14, 0, 0)
        node_version = tuple(
            int(part) for part in re.match(
                r"v(\d+)\.(\d+)\.(\d+)", subprocess.run(
                    [node, "--version"], check=True, capture_output=True,
                    text=True, timeout=30).stdout.strip()
            ).groups()
        )
        if node_version < required:
            self.skipTest(
                f"node {node_version} predates the dashboard syntax floor "
                f"{required}; the repository targets node 22"
            )
        for path in [ENTRY] + _module_files():
            # The dashboard modules are ES modules but carry a .js
            # extension with no package.json scope, so `node --check
            # <path>` parses them as CommonJS and fails on the import
            # statement. Checking the SOURCE through stdin with an
            # explicit module input type verifies the same syntax under
            # the correct module goal on every supported node version.
            subprocess.run(
                [node, "--check", "--input-type=module"],
                input=path.read_bytes(), check=True,
                capture_output=True, timeout=30)

    def test_entry_assigns_the_late_bound_hooks(self):
        source = ENTRY.read_text(encoding="utf-8")
        self.assertIn("app.refresh = refresh;", source)
        self.assertIn("app.changeView = changeView;", source)

    def test_opencode_go_usage_is_an_explicit_operator_action(self):
        html = (GATEWAY / "dashboard.html").read_text(encoding="utf-8")
        entry = ENTRY.read_text(encoding="utf-8")
        opencode = (MODULES / "opencode_console.js").read_text(encoding="utf-8")
        self.assertIn('id="opencode-go-usage-account"', html)
        self.assertIn('id="opencode-go-usage-refresh"', html)
        self.assertIn('$("opencode-go-usage-refresh")', entry)
        self.assertIn('addEventListener("click", loadOpenCodeGoUsage)', entry)
        self.assertIn('export async function loadOpenCodeGoUsage()', opencode)
        self.assertIn('Usage is fetched only when you click Check Go usage.', opencode)
        self.assertIn('const previous = select.value;', opencode)
        self.assertIn('if (accounts.includes(previous)) select.value = previous;', opencode)

    def test_opencode_catalog_is_account_scoped_and_operator_triggered(self):
        html = (GATEWAY / "dashboard.html").read_text(encoding="utf-8")
        entry = ENTRY.read_text(encoding="utf-8")
        opencode = (MODULES / "opencode_console.js").read_text(encoding="utf-8")
        self.assertIn('id="opencode-catalog-account"', html)
        self.assertIn('id="opencode-catalog-refresh"', html)
        self.assertIn('id="opencode-catalog-sync"', html)
        self.assertIn('$("opencode-catalog-refresh")', entry)
        self.assertIn('addEventListener("click", loadOpenCodeCatalog)', entry)
        self.assertIn('addEventListener("click", syncSelectedOpenCodeModels)', entry)
        self.assertIn('export async function loadOpenCodeCatalog()', opencode)
        self.assertIn('export async function syncSelectedOpenCodeModels()', opencode)
        self.assertIn('Catalog is fetched only when you click Fetch model inventory.', opencode)

    def test_opencode_catalog_displays_all_projected_token_limits(self):
        html = (GATEWAY / "dashboard.html").read_text(encoding="utf-8")
        opencode = (MODULES / "opencode_console.js").read_text(encoding="utf-8")
        self.assertIn("<th>Input</th>", html)
        self.assertIn("<th>Context</th>", html)
        self.assertIn("<th>Output</th>", html)
        self.assertIn('cell(row, model.limit?.input ?? "unknown")', opencode)
        self.assertEqual(html.count('id="opencode-catalog-rows"'), 1)
        self.assertIn('id="opencode-catalog-rows"><tr><td colspan="11"', html)
        self.assertEqual(opencode.count('emptyRow(rows, 11,'), 4)
        self.assertIn('cell(row, supported ? "Supported" : "Unsupported by Locus")',
                      opencode)
        self.assertIn('checkbox.disabled = !catalogSnapshot.registration_available || !supported',
                      opencode)

    def test_opencode_provider_setup_suggests_separate_go_and_zen_targets(self):
        html = (GATEWAY / "dashboard.html").read_text(encoding="utf-8")
        credentials = (MODULES / "credentials.js").read_text(encoding="utf-8")
        self.assertIn('For OpenCode Go use <code>opencode_go</code>', html)
        self.assertIn('for OpenCode Zen use <code>opencode_zen</code>', html)
        self.assertIn('new Set(["opencode_go", "opencode_zen"])', credentials)

    def test_application_key_scope_suggestions_are_generation_backed(self):
        html = (GATEWAY / "dashboard.html").read_text(encoding="utf-8")
        credentials = (MODULES / "credentials.js").read_text(encoding="utf-8")
        for option_id in (
                "client-key-model-options", "client-key-provider-options",
                "client-key-account-options"):
            self.assertIn(f'id="{option_id}"', html)
        self.assertIn('populateClientKeyScopeOptions(result.scope_options || {})',
                      credentials)
        self.assertIn('name="principal_id"', html)
        self.assertIn('principal_id: principalId', credentials)
        self.assertIn('key.principal_id || key.name', credentials)
        self.assertIn('export function populateClientKeyScopeOptions', credentials)

    def test_client_key_policy_draft_is_cas_published_without_issuing_key(self):
        source = (MODULES / "credentials.js").read_text(encoding="utf-8")
        self.assertIn("async function publishKeyPermissionDraft(plan, message)",
                      source)
        self.assertIn("current.generation !== generation", source)
        self.assertIn("config.client_quotas = { ...currentQuotas", source)
        self.assertIn("max_concurrent_requests: maxConcurrent", source)
        self.assertIn('api("/api/policies", {', source)
        self.assertIn("expected_generation: generation", source)
        self.assertIn("No key will be issued by this action.", source)
        self.assertIn('publish.textContent = "Review access and quota draft"', source)
        self.assertIn('name="max_concurrent_requests"', source)
        self.assertIn('config.client_quotas = { ...currentQuotas', source)
        self.assertIn('Choose a positive whole-number concurrency quota', source)
        self.assertNotIn("This draft is not applied automatically.", source)
        self.assertIn("updates the active runtime only", source)
        self.assertIn("review the updated plan before creating one", source)


if __name__ == "__main__":
    unittest.main()
