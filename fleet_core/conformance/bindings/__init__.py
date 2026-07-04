""

from __future__ import annotations

import contextlib
import importlib
import os
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Optional

from fleet_core.conformance.faults import TransportGate

__all__ = [
    "BindingUnavailable",
    "BoundContext",
    "set_env",
    "get_binding",
    "VENUES",
]

VENUES = ("fake", "hl", "pacifica", "extended", "nado")

class BindingUnavailable(RuntimeError):
    ""

@dataclass
class BoundContext:
    ""

    venue: str
    client: Any
    gate: TransportGate
    scenario: Any
    make_client: Callable[[], Any]
    stack: contextlib.ExitStack = field(default_factory=contextlib.ExitStack)
    raw_adapter: Any = None
    partial_outage_match: Optional[Callable[[Dict[str, Any]], bool]] = None

    def reset(self) -> None:
        ""
        self.gate.clear_faults()
        self.gate.clear_calls()
        self.scenario.reset()
        self.client = self.make_client()

    def close(self) -> None:
        self.stack.close()

@contextlib.contextmanager
def set_env(env: Dict[str, str]):
    ""
    saved: Dict[str, Optional[str]] = {}
    for k, v in env.items():
        saved[k] = os.environ.get(k)
        os.environ[k] = v
    try:
        yield
    finally:
        for k, old in saved.items():
            if old is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = old

def get_binding(venue: str):
    ""
    venue = (venue or "").strip().lower()
    if venue not in VENUES:
        raise BindingUnavailable(
            "unknown venue %r — expected one of %s" % (venue, list(VENUES)))
    return importlib.import_module(
        "fleet_core.conformance.bindings.%s" % venue)
