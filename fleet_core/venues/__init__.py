""

from __future__ import annotations

from importlib import import_module

__all__ = ["get_client"]

def get_client(venue: str, *args, **kwargs):
    ""
    name = (venue or "").strip().lower()
    mod = import_module("fleet_core.venues.%s" % name)
    return mod.get_client(*args, **kwargs)
