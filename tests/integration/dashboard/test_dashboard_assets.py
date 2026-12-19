from gateway.dashboard_assets import DashboardAssetResolver


def test_static_asset_resolver_preserves_allowlists_and_path_behavior(tmp_path):
    (tmp_path / "dashboard.css").write_bytes(b"css")
    (tmp_path / "dashboard_modules").mkdir()
    (tmp_path / "dashboard_modules" / "state.js").write_bytes(b"module")
    (tmp_path / "dashboard_fonts").mkdir()
    (tmp_path / "dashboard_fonts" / "IBMPlexSans-Regular.woff2").write_bytes(b"font")
    resolver = DashboardAssetResolver(str(tmp_path))

    css = resolver.resolve("/static/dashboard.css", "/static/dashboard.css")
    assert (css.status, css.body, css.content_type) == (
        200, b"css", "text/css; charset=utf-8")
    assert resolver.resolve(
        "/static/dashboard.css?x=1", "/static/dashboard.css") is None

    module = resolver.resolve(
        "/static/dashboard_modules/state.js",
        "/static/dashboard_modules/state.js")
    assert (module.status, module.body, module.content_type) == (
        200, b"module", "text/javascript; charset=utf-8")
    assert resolver.resolve(
        "/static/dashboard_modules/%2e%2e.js",
        "/static/dashboard_modules/%2e%2e.js").status == 404
    assert resolver.resolve(
        "/static/dashboard_modules/sub/state.js",
        "/static/dashboard_modules/sub/state.js").status == 404

    font = resolver.resolve(
        "/static/fonts/IBMPlexSans-Regular.woff2",
        "/static/fonts/IBMPlexSans-Regular.woff2")
    assert (font.status, font.body, font.content_type) == (
        200, b"font", "font/woff2")
    assert resolver.resolve(
        "/static/fonts/private.woff2", "/static/fonts/private.woff2").status == 404
    assert resolver.resolve("/api/status", "/api/status") is None
