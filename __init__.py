"""Universal LAN Render Worker & Client package.

Zero third-party dependencies for core FFmpeg offloading (Python 3.9+ stdlib only).
"""
from __future__ import annotations

__all__ = [
    "RenderClient",
    "RenderPool",
    "WorkerInfo",
    "default_local_slots",
    "discover_workers",
    "get_pool_or_none",
]


def __getattr__(name: str):
    if name in __all__:
        from . import client
        return getattr(client, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
