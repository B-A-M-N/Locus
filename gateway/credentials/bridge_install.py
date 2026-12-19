"""Install the Chromium Native Messaging registration for Locus credentials."""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import stat
from pathlib import Path

HOST_NAME = "org.locus.credential_bridge"
_EXTENSION_ID = re.compile(r"[a-p]{32}\Z")
_BROWSERS = {
    "chrome": Path(".config/google-chrome/NativeMessagingHosts"),
    "chromium": Path(".config/chromium/NativeMessagingHosts"),
    "brave": Path(".config/BraveSoftware/Brave-Browser/NativeMessagingHosts"),
}


def _private_directory(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) & 0o022):
        raise ValueError("credential bridge directory must be private and user-owned")
    os.chmod(path, 0o700)


def install(extension_id: str, socket_path: str, browser: str,
            *, home: Path | None = None,
            host_path: str | None = None) -> tuple[Path, Path]:
    if not _EXTENSION_ID.fullmatch(extension_id):
        raise ValueError("extension id must be the 32-character Chromium id")
    selected_browser = browser.strip().lower()
    if selected_browser not in _BROWSERS:
        raise ValueError("browser must be chrome, chromium, or brave")
    socket_file = Path(socket_path)
    if not socket_file.is_absolute() or len(str(socket_file)) > 100:
        raise ValueError("credential socket path must be absolute and at most 100 characters")
    executable = host_path or shutil.which("locus-credential-native-host")
    if not executable or not Path(executable).is_absolute():
        raise ValueError("install the Locus credential native-host command first")
    root = home or Path.home()
    config_dir = root / ".config" / "locus"
    native_dir = root / _BROWSERS[selected_browser]
    _private_directory(config_dir)
    _private_directory(native_dir)
    config_path = config_dir / "credential-bridge.json"
    manifest_path = native_dir / (HOST_NAME + ".json")
    for path in (config_path, manifest_path):
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()):
            raise ValueError("refusing to replace a non-regular or foreign-owned bridge file")

    config = json.dumps({"socket_path": str(socket_file)}, separators=(",", ":")) + "\n"
    manifest = {
        "name": HOST_NAME,
        "description": "Local Locus provider credential handoff",
        "path": executable,
        "type": "stdio",
        "allowed_origins": [f"chrome-extension://{extension_id}/"],
    }
    _atomic_private_write(config_path, config.encode("utf-8"))
    _atomic_private_write(
        manifest_path,
        (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
    )
    return config_path, manifest_path


def _atomic_private_write(path: Path, data: bytes) -> None:
    temporary = path.with_name(path.name + ".new")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(temporary, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        os.chmod(path, 0o600)
    except BaseException:
        try:
            temporary.unlink()
        except OSError:
            pass
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extension-id", required=True)
    parser.add_argument("--socket", required=True, dest="socket_path")
    parser.add_argument("--browser", choices=sorted(_BROWSERS), required=True)
    args = parser.parse_args(argv)
    try:
        config, manifest = install(args.extension_id, args.socket_path, args.browser)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print("Credential bridge installed.")
    print(f"Private config: {config}")
    print(f"Native host manifest: {manifest}")
    return 0


if __name__ == "__main__":  # pragma: no cover - console entry point
    raise SystemExit(main())
