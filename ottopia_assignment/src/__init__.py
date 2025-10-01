"""Ottopia assignment package."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

__all__ = ["packet_buffer", "watchdog", "main"]


def __getattr__(name: str) -> Any:
	if name in __all__:
		module = import_module(f"{__name__}.{name}")
		globals()[name] = module
		return module
	raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


if TYPE_CHECKING:  # pragma: no cover - for static type checkers only
	from . import main as _main
	from . import packet_buffer as _packet_buffer
	from . import watchdog as _watchdog

	main = _main
	packet_buffer = _packet_buffer
	watchdog = _watchdog
