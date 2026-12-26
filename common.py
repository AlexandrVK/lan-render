"""Shared protocol helpers, config loading, and safe placeholder resolution for lan_render."""
from __future__ import annotations

import hashlib
import json
import os
import pathlib
import re
from typing import Any

PROTOCOL_VERSION = 1
DISCOVER_MAGIC = "LAN_RENDER_DISCOVER"
WORKER_MAGIC = "LAN_RENDER_WORKER"

DEFAULT_DISCOVERY_PORT = 45871
DEFAULT_HTTP_PORT = 45872
DEFAULT_CACHE_GB = 10.0

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")

PKG_DIR = pathlib.Path(__file__).resolve().parent
CONFIG_PATH = PKG_DIR / "config.json"


def load_config(config_path: pathlib.Path | None = None) -> dict[str, Any]:
    """Load default config from config.json with environment variable overrides."""
    cfg: dict[str, Any] = {
        "token": "",
        "discovery_port": DEFAULT_DISCOVERY_PORT,
        "http_port": DEFAULT_HTTP_PORT,
        "max_jobs": 0,
        "cache_gb": DEFAULT_CACHE_GB,
        "allow_python": True,
    }
    path = config_path or CONFIG_PATH
    if path.exists():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                cfg.update(loaded)
        except (OSError, ValueError):
            pass

    if os.environ.get("LAN_RENDER_TOKEN"):
        cfg["token"] = os.environ["LAN_RENDER_TOKEN"]
    if os.environ.get("LAN_RENDER_DISCOVERY_PORT"):
        cfg["discovery_port"] = int(os.environ["LAN_RENDER_DISCOVERY_PORT"])
    if os.environ.get("LAN_RENDER_HTTP_PORT"):
        cfg["http_port"] = int(os.environ["LAN_RENDER_HTTP_PORT"])
    return cfg


def sha256_file(path: pathlib.Path, chunk_size: int = 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def is_valid_sha256(val: str) -> bool:
    return isinstance(val, str) and bool(SHA256_RE.match(val))


def is_safe_filename(name: str) -> bool:
    if not isinstance(name, str) or not SAFE_NAME_RE.match(name):
        return False
    if name in (".", "..") or ".." in name:
        return False
    return True
