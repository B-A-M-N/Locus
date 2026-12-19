"""Allowlisted static asset lookup for the local dashboard."""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


_DASHBOARD_FONTS = frozenset({
    "IBMPlexSans-Regular.woff2", "IBMPlexSans-Medium.woff2",
    "IBMPlexSans-SemiBold.woff2", "IBMPlexSans-Bold.woff2",
    "IBMPlexMono-Regular.woff2", "IBMPlexMono-Medium.woff2",
    "IBMPlexMono-SemiBold.woff2",
})
_DASHBOARD_MODULE_PATH = re.compile(r"[A-Za-z0-9_-]+\.js")
_DASHBOARD_MODULE_PREFIX = "/static/dashboard_modules/"
_NOT_FOUND = b"Not found"
_TEXT_CONTENT_TYPE = "text/plain; charset=utf-8"


@dataclass(frozen=True)
class DashboardAssetResponse:
    """Resolved local asset bytes and the HTTP representation metadata."""

    status: int
    body: bytes
    content_type: str


class DashboardAssetResolver:
    """Resolve only the dashboard's shipped CSS, JS modules, and fonts."""

    def __init__(self, asset_dir: Optional[str]) -> None:
        self.asset_dir = asset_dir

    def resolve(self, raw_path: str, path: Optional[str] = None
                ) -> Optional[DashboardAssetResponse]:
        """Return an asset response for a recognized path, else ``None``.

        The entry CSS/JS paths intentionally match the original raw request
        target (queries do not match). Module and font routes use the parsed
        URL path and retain their strict filename allowlists.
        """
        path = raw_path.split("?", 1)[0] if path is None else path
        if raw_path in ("/static/dashboard.css", "/static/dashboard.js"):
            filename = ("dashboard.css" if raw_path.endswith(".css")
                        else "dashboard.js")
            content_type = ("text/css; charset=utf-8" if filename.endswith(".css")
                            else "text/javascript; charset=utf-8")
            relative = filename
        elif path.startswith(_DASHBOARD_MODULE_PREFIX):
            filename = path[len(_DASHBOARD_MODULE_PREFIX):]
            if not _DASHBOARD_MODULE_PATH.fullmatch(filename):
                return self._not_found()
            relative = str(Path("dashboard_modules") / filename)
            content_type = "text/javascript; charset=utf-8"
        elif path.startswith("/static/fonts/"):
            filename = path.rsplit("/", 1)[-1]
            if filename not in _DASHBOARD_FONTS:
                return self._not_found()
            relative = str(Path("dashboard_fonts") / filename)
            content_type = "font/woff2"
        else:
            return None

        if not self.asset_dir:
            return self._not_found()
        try:
            body = (Path(self.asset_dir) / relative).read_bytes()
        except OSError:
            return self._not_found()
        return DashboardAssetResponse(200, body, content_type)

    @staticmethod
    def _not_found() -> DashboardAssetResponse:
        return DashboardAssetResponse(404, _NOT_FOUND, _TEXT_CONTENT_TYPE)
