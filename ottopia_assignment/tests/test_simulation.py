from __future__ import annotations

"""Integration-oriented tests for the full simulation pipeline."""

from pathlib import Path
from typing import Any, Dict, List, cast

from ottopia_assignment.src.main import (
    SimulationConfig,
    build_log_payload,
    format_summary_lines,
    run_simulation,
    write_json_log,
    write_text_log,
)
from ottopia_assignment.src.packet_buffer import Packet


def test_simulation_statistics_are_consistent() -> None:
    """End-to-end run yields self-consistent buffer statistics and outputs."""
    config = SimulationConfig(
        count=20,
        loss_rate=0.2,
        dup_rate=0.1,
        reorder_prob=0.2,
        seed=2024,
        gap_confirm_threshold=1,
        timeout_s=1.5,
        heartbeat_skip_seconds=1.0,
        max_buffer=32,
    )

    result = run_simulation(config)
    stats = result.stats

    assert stats.received == result.total_packets
    assert stats.received == stats.emitted + stats.dropped
    assert result.watchdog_triggered is True
    assert len(result.outputs) == stats.emitted + stats.missing
    assert any(not isinstance(item, Packet) for item in result.outputs)


def test_run_simulation_emits_events() -> None:
    """The simulation publishes heartbeat and emission events to observers."""
    config = SimulationConfig(count=5, loss_rate=0.0, dup_rate=0.0, reorder_prob=0.0, seed=99)

    events = []

    def capture(event):
        events.append(event)

    result = run_simulation(config, on_event=capture)

    kinds = [event.kind for event in events]
    assert "watchdog_beat" in kinds
    assert any(event.kind == "packet_emitted" for event in events)
    assert events[0].kind == "watchdog_beat"
    assert result.stats.received == config.count


def test_tick_sleep_invoked_when_provided() -> None:
    """Providing ``tick_sleep`` results in deterministic timing callbacks."""
    config = SimulationConfig(count=4, loss_rate=0.0, dup_rate=0.0, reorder_prob=0.0, seed=7)

    durations = []

    def fake_sleep(duration: float) -> None:
        durations.append(duration)

    run_simulation(config, tick_sleep=fake_sleep)

    assert durations
    assert all(abs(duration - 0.1) < 1e-6 for duration in durations)
    assert len(durations) == config.count


def test_build_log_payload_contains_expected_sections() -> None:
    """Structured log payload contains config, summary, outputs, and events."""
    config = SimulationConfig(count=3, seed=1, loss_rate=0.0, dup_rate=0.0, reorder_prob=0.0)
    events = []
    result = run_simulation(config, on_event=events.append)

    payload = build_log_payload(result, events)

    payload_dict = cast(Dict[str, Any], payload)
    assert "config" in payload_dict
    summary = cast(Dict[str, Any], payload_dict["summary"])
    outputs = cast(List[Dict[str, Any]], payload_dict["outputs"])
    event_entries = cast(List[Dict[str, Any]], payload_dict["events"])

    assert summary["total_packets"] == result.total_packets
    assert len(outputs) == len(result.outputs)
    assert event_entries[0]["kind"] == "watchdog_beat"


def test_json_and_text_logs_are_written(tmp_path) -> None:
    """Both JSON and text log writers persist the collected run details."""
    config = SimulationConfig(count=4, seed=2, loss_rate=0.0, dup_rate=0.0, reorder_prob=0.0)
    events = []
    result = run_simulation(config, on_event=events.append)
    summary = format_summary_lines(result)

    json_path = tmp_path / "run.json"
    text_path = tmp_path / "run.txt"

    write_json_log(json_path, result, events)
    write_text_log(text_path, summary, result, events)

    data = json_path.read_text(encoding="utf-8")
    assert "\"events\"" in data

    text = text_path.read_text(encoding="utf-8")
    assert "Packets received" in text
    assert any("packet_arrival" in line for line in text.splitlines())
