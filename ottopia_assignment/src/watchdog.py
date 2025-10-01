"""Heartbeat watchdog implementation.

The watchdog mirrors a common safety mechanism in robotics: components must
emit periodic heartbeats to prove they are still responsive. If the timeout
window elapses without a new beat, :meth:`Watchdog.is_alive` returns ``False``
and the simulation pauses packet emissions until the next beat arrives.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class Watchdog:
    """Tracks heartbeat liveness within a timeout window.

    Attributes:
        timeout_s: Maximum number of seconds between consecutive beats before
            considering the watchdog dead.
        last_beat: Timestamp of the most recent beat in seconds. ``None``
            indicates that no heartbeat has been received yet.
    """

    timeout_s: float
    last_beat: Optional[float] = None

    def __post_init__(self) -> None:
        if self.timeout_s <= 0:
            raise ValueError("timeout_s must be positive")

    def beat(self, now_s: float) -> None:
        """Record a heartbeat at ``now_s`` seconds.

        This method should be called whenever the monitored component reports a
        heartbeat. Passing the current simulation time keeps the watchdog's
        internal state deterministic during tests.
        """

        if now_s < 0:
            raise ValueError("now_s must be non-negative")
        logger.debug("Watchdog beat at %.3f", now_s)
        self.last_beat = now_s

    def is_alive(self, now_s: float) -> bool:
        """Return whether the watchdog is alive at ``now_s`` seconds.

        The watchdog is considered alive if at least one heartbeat has been
        received and the time elapsed since the most recent beat does not exceed
        ``timeout_s``. Callers typically gate emissions or other side effects on
        this boolean.
        """

        if now_s < 0:
            raise ValueError("now_s must be non-negative")
        if self.last_beat is None:
            logger.debug("Watchdog has not yet received a beat")
            return False
        alive = (now_s - self.last_beat) <= self.timeout_s
        logger.debug(
            "Watchdog check at %.3f (last beat %.3f, timeout %.3f): %s",
            now_s,
            self.last_beat,
            self.timeout_s,
            "alive" if alive else "dead",
        )
        return alive
