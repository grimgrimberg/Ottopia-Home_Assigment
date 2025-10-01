from __future__ import annotations

"""Unit tests for the watchdog, covering lifecycle and validation edges."""

import pytest

from ottopia_assignment.src.watchdog import Watchdog


def test_watchdog_reports_false_without_beats() -> None:
    """Without any initial beat the watchdog reports dead then alive after a beat."""
    watchdog = Watchdog(timeout_s=1.0)
    assert watchdog.is_alive(0.0) is False
    watchdog.beat(0.1)
    assert watchdog.is_alive(0.9) is True
    assert watchdog.is_alive(1.2) is False


def test_watchdog_recovers_after_new_beat() -> None:
    """Watchdog resets to alive once a new beat arrives after timing out."""
    watchdog = Watchdog(timeout_s=1.0)
    watchdog.beat(0.0)
    assert watchdog.is_alive(0.5) is True
    assert watchdog.is_alive(1.1) is False
    watchdog.beat(2.0)
    assert watchdog.is_alive(2.5) is True


def test_watchdog_validates_inputs() -> None:
    """Negative time inputs and zero timeouts raise ``ValueError``."""
    with pytest.raises(ValueError):
        Watchdog(timeout_s=0.0)

    watchdog = Watchdog(timeout_s=1.0)
    with pytest.raises(ValueError):
        watchdog.beat(-0.1)
    watchdog.beat(0.0)
    with pytest.raises(ValueError):
        watchdog.is_alive(-0.1)
