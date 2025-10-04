"""Simulation CLI for the Ottopia packet buffer assignment."""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import sys
import time
from collections import deque
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Callable, Deque, Iterable, List, Literal, Sequence

from .packet_buffer import (
    BufferStats,
    EmitItem,
    Packet,
    PacketBuffer,
    PacketBufferSnapshot,
    PacketPushResult,
)
from .watchdog import Watchdog

logger = logging.getLogger(__name__)

ARRIVAL_INTERVAL = 0.1
HEARTBEAT_INTERVAL = 1.0


@dataclass(slots=True)
class SimulationConfig:
    """Configuration knobs for the simulated stream."""

    count: int = 50
    loss_rate: float = 0.05
    dup_rate: float = 0.05
    reorder_prob: float = 0.1
    seed: int = 1234
    gap_confirm_threshold: int = 1
    timeout_s: float = 2.0
    heartbeat_skip_seconds: float = 3.0
    max_buffer: int = 4096


@dataclass(slots=True)
class SimulationResult:
    """Outcome of a simulation run."""

    config: SimulationConfig
    stats: BufferStats
    outputs: List[EmitItem]
    total_packets: int
    watchdog_triggered: bool
    final_time: float


EventKind = Literal[
    "packet_arrival",
    "packet_buffered",
    "packet_drop_old",
    "packet_drop_duplicate",
    "packet_emitted",
    "packet_missing",
    "watchdog_beat",
    "watchdog_dead",
    "watchdog_alive",
    "heartbeat_skipped",
]


@dataclass(slots=True)
class SimulationEvent:
    """Represents a notable moment during the simulation."""

    time: float
    kind: EventKind
    seq: int | None = None
    payload: str | None = None
    message: str | None = None
    stats: BufferStats | None = None
    snapshot: PacketBufferSnapshot | None = None
    watchdog_alive: bool | None = None


DEFAULT_CONFIG = SimulationConfig()


def format_summary_lines(result: SimulationResult) -> List[str]:
    return [
        f"Packets received: {result.stats.received}",
        f"Emitted: {result.stats.emitted}",
        f"Dropped: {result.stats.dropped}",
        f"Missing: {result.stats.missing}",
        f"Watchdog triggered: {'Yes' if result.watchdog_triggered else 'No'}",
    ]


def _serialize_output(item: EmitItem) -> dict[str, object]:
    if isinstance(item, Packet):
        return {"type": "packet", "seq": item.seq, "payload": item.payload}
    return {"type": "missing", "seq": item[1]}


def _serialize_event(event: SimulationEvent) -> dict[str, object]:
    payload: dict[str, object] = {
        "time": event.time,
        "kind": event.kind,
    }
    if event.seq is not None:
        payload["seq"] = event.seq
    if event.payload is not None:
        payload["payload"] = event.payload
    if event.message is not None:
        payload["message"] = event.message
    if event.watchdog_alive is not None:
        payload["watchdog_alive"] = event.watchdog_alive
    if event.stats is not None:
        payload["stats"] = asdict(event.stats)
    if event.snapshot is not None:
        payload["snapshot"] = asdict(event.snapshot)
    return payload


def build_log_payload(
    result: SimulationResult,
    events: Iterable[SimulationEvent],
) -> dict[str, object]:
    event_list = list(events)
    return {
        "config": asdict(result.config),
        "summary": {
            **asdict(result.stats),
            "watchdog_triggered": result.watchdog_triggered,
            "final_time": result.final_time,
            "total_packets": result.total_packets,
        },
        "outputs": [_serialize_output(item) for item in result.outputs],
        "events": [_serialize_event(event) for event in event_list],
    }


def write_json_log(
    path: Path,
    result: SimulationResult,
    events: Iterable[SimulationEvent],
) -> None:
    data = build_log_payload(result, events)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2)


def write_text_log(
    path: Path,
    summary_lines: Iterable[str],
    result: SimulationResult,
    events: Iterable[SimulationEvent],
) -> None:
    event_list = list(events)
    arrivals = [e for e in event_list if e.kind == "packet_arrival"]
    lines = [
        "Ottopia Simulation Log",
        "=" * 26,
        "",
    ]
    lines.extend(summary_lines)
    lines.append("")
    lines.append("Outputs (emitted order):")
    if result.outputs:
        for item in result.outputs:
            if isinstance(item, Packet):
                lines.append(f"  seq={item.seq:4d} payload={item.payload}")
            else:
                lines.append(f"  missing seq={item[1]:4d}")
    else:
        lines.append("  (none)")

    lines.append("")
    lines.append("Packets received (arrival order):")
    if arrivals:
        for event in arrivals:
            payload = f" payload={event.payload}" if event.payload is not None else ""
            lines.append(f"  t={event.time:6.2f}s seq={event.seq}{payload}")
    else:
        lines.append("  (none recorded)")

    lines.append("")
    lines.append("Selected events:")
    if event_list:
        for event in event_list[:100]:
            message = event.message or ""
            lines.append(f"  [{event.time:6.2f}s] {event.kind}: {message}")
        if len(event_list) > 100:
            lines.append(f"  ... ({len(event_list) - 100} more events omitted)")
    else:
        lines.append("  (none)")

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def _clone_stats(stats: BufferStats) -> BufferStats:
    """Create a defensive copy of ``BufferStats`` for event snapshots."""

    return BufferStats(
        received=stats.received,
        emitted=stats.emitted,
        dropped=stats.dropped,
        missing=stats.missing,
    )


def _make_tick_scheduler(scale: float) -> Callable[[float], None]:
    """Return a monotonic sleep helper that minimises drift between ticks."""

    if scale <= 0:

        def _no_sleep(_: float) -> None:
            return None

        return _no_sleep

    next_deadline = time.perf_counter()

    def _sleep(interval: float) -> None:
        nonlocal next_deadline
        next_deadline += interval * scale
        remaining = next_deadline - time.perf_counter()
        if remaining > 0:
            time.sleep(remaining)
        else:
            # If we are behind schedule, reset the deadline so future ticks do
            # not accumulate additional lag.
            next_deadline = time.perf_counter()

    return _sleep


class RealtimeRenderer:
    """ASCII dashboard for real-time feedback.

    The renderer mirrors the mental model shown during the interview demos. It
    keeps rolling statistics, the latest buffer snapshot, and a short history of
    notable events so observers can reason about watchdog timeouts and missing
    packets without diving into logs.
    """

    def __init__(
        self,
        config: SimulationConfig,
        *,
        history: int = 10,
        refresh_interval: float = 0.1,
    ) -> None:
        self._config = config
        self._history: Deque[str] = deque(maxlen=history)
        self._refresh_interval = max(refresh_interval, 0.05)
        self._last_render_wall = 0.0
        self._stats = BufferStats()
        self._snapshot = PacketBufferSnapshot(next_seq=1, last_emitted=0, buffered=0)
        self._watchdog_alive = True
        self._sim_time = 0.0

    def handle_event(self, event: SimulationEvent) -> None:
        """Update the dashboard state with a new simulation event."""
        self._sim_time = event.time
        if event.stats is not None:
            self._stats = event.stats
        if event.snapshot is not None:
            self._snapshot = event.snapshot
        if event.watchdog_alive is not None:
            self._watchdog_alive = event.watchdog_alive
        if event.message:
            self._history.appendleft(f"[{event.time:6.2f}s] {event.message}")

        now = time.perf_counter()
        if now - self._last_render_wall >= self._refresh_interval:
            self.render()
            self._last_render_wall = now

    def finalize(self, result: SimulationResult) -> None:
        """Render one last frame when the simulation completes."""
        self._stats = result.stats
        self.render(final=True)

    def render(self, *, final: bool = False) -> None:
        """Write the dashboard contents to stdout.

        When ``final`` is ``True`` the renderer prints a trailing newline so
        that subsequent CLI messages start on a fresh line.
        """
        bar_received = self._format_bar(self._stats.received, self._config.count)
        bar_emitted = self._format_bar(self._stats.emitted, self._config.count)
        watchdog_state = "Alive" if self._watchdog_alive else "DEAD"
        header = "REAL-TIME PACKET FLOW"

        lines = [
            f"┏━ {header:<45} ━┓",
            f"┃ Watchdog: {watchdog_state:<6} │ Sim time: {self._sim_time:6.2f}s ┃",
            "┣━ Stats ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┫",
            (
                f"┃ Received: {self._stats.received:4d}/{self._config.count:<4d}"
                f"  Dropped: {self._stats.dropped:4d}  Missing: {self._stats.missing:4d} ┃"
            ),
            (
                f"┃ Emitted: {self._stats.emitted:4d}"
                f"  Buffered: {self._snapshot.buffered:3d}"
                f"  Next seq: {self._snapshot.next_seq:4d}      ┃"
            ),
            "┣━ Progress ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┫",
            f"┃ RX {bar_received} ┃",
            f"┃ TX {bar_emitted} ┃",
            "┣━ Recent events ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┫",
        ]

        if self._history:
            for entry in list(self._history)[:6]:
                lines.append(f"┃ {entry:<54} ┃")
        else:
            lines.append("┃ (waiting for activity)                         ┃")

        lines.append("┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛")

        prefix = ""
        if os.name == "nt":
            os.system("cls")
            prefix = "\033[H"
        else:
            prefix = "\033[2J\033[H"

        output = "\n".join(lines)
        if final:
            output += "\n"

        sys.stdout.write(prefix + output)
        sys.stdout.flush()

    @staticmethod
    def _format_bar(current: int, expected: int, width: int = 40) -> str:
        expected = max(expected, 1)
        ratio = min(current / expected, 1.0)
        filled = int(ratio * width)
        bar = "█" * filled + "░" * (width - filled)
        return f"{bar} {ratio*100:5.1f}%"


def run_simulation(
    config: SimulationConfig,
    *,
    on_event: Callable[[SimulationEvent], None] | None = None,
    tick_sleep: Callable[[float], None] | None = None,
) -> SimulationResult:
    """Execute the simulation and return collected statistics.

    The routine drives the full lifecycle: it builds a packet stream with
    controlled disorder, feeds packets through :class:`PacketBuffer`, advances a
    :class:`Watchdog`, and optionally publishes rich event objects for the live
    dashboard or structured logs.
    """

    rng = random.Random(config.seed)
    packets = _build_packet_stream(config, rng)

    buffer = PacketBuffer(
        gap_confirm_threshold=config.gap_confirm_threshold,
        max_buffer=config.max_buffer,
    )
    watchdog = Watchdog(timeout_s=config.timeout_s)
    watchdog.beat(0.0)

    current_time = 0.0
    next_heartbeat_time = HEARTBEAT_INTERVAL
    skip_start = config.heartbeat_skip_seconds
    skip_end = skip_start + config.timeout_s + HEARTBEAT_INTERVAL
    watchdog_triggered = False
    outputs: List[EmitItem] = []
    prev_alive = True

    # ``publish`` is a tiny closure that guards optional telemetry sinks. It is
    # no-op when neither live mode nor logging is enabled.
    def publish(
        kind: EventKind,
        *,
        seq: int | None = None,
        payload: str | None = None,
        message: str | None = None,
        watchdog_state: bool | None = None,
        time_stamp: float | None = None,
    ) -> None:
        if on_event is None:
            return
        on_event(
            SimulationEvent(
                time=time_stamp if time_stamp is not None else current_time,
                kind=kind,
                seq=seq,
                payload=payload,
                message=message,
                stats=_clone_stats(buffer.stats),
                snapshot=buffer.snapshot(),
                watchdog_alive=watchdog_state,
            )
        )

    publish(
        "watchdog_beat",
        message="Initial heartbeat",
        watchdog_state=True,
        time_stamp=0.0,
    )

    for packet in packets:
        if tick_sleep is not None:
            tick_sleep(ARRIVAL_INTERVAL)
        current_time += ARRIVAL_INTERVAL

        publish(
            "packet_arrival",
            seq=packet.seq,
            payload=packet.payload,
            message=f"Packet {packet.seq} arrived",
        )

        next_heartbeat_time = _deliver_heartbeats(
            watchdog,
            current_time,
            next_heartbeat_time,
            skip_start,
            skip_end,
            publish,
        )

        alive = watchdog.is_alive(current_time)
        if alive != prev_alive:
            publish(
                "watchdog_alive" if alive else "watchdog_dead",
                message="Watchdog recovered" if alive else "Watchdog timeout",
                watchdog_state=alive,
            )
        prev_alive = alive
        if not alive:
            watchdog_triggered = True

        # Insert the packet into the buffer and surface the outcome for
        # debugging (stored vs. dropped).
        result = buffer.push(packet)
        if result is PacketPushResult.STORED:
            publish(
                "packet_buffered",
                seq=packet.seq,
                payload=packet.payload,
                message=f"Buffered seq {packet.seq}",
            )
        elif result is PacketPushResult.DROPPED_OLD:
            publish("packet_drop_old", seq=packet.seq, message=f"Dropped old seq {packet.seq}")
        else:
            publish(
                "packet_drop_duplicate",
                seq=packet.seq,
                message=f"Dropped duplicate seq {packet.seq}",
            )

        if alive:
            for item in buffer.emit_ready():
                if isinstance(item, Packet):
                    outputs.append(item)
                    publish(
                        "packet_emitted",
                        seq=item.seq,
                        payload=item.payload,
                        message=f"Emitted seq {item.seq}",
                    )
                else:
                    outputs.append(item)
                    publish(
                        "packet_missing",
                        seq=item[1],
                        message=f"Gap confirmed seq {item[1]}",
                    )

    # Final heartbeats to flush remaining items.
    flush_time = max(current_time, next_heartbeat_time)
    final_beat_time = max(flush_time, skip_end + HEARTBEAT_INTERVAL)
    if not (skip_start <= final_beat_time < skip_end):
        watchdog.beat(final_beat_time)
        publish(
            "watchdog_beat",
            message="Final heartbeat",
            watchdog_state=True,
            time_stamp=final_beat_time,
        )
    current_time = max(current_time, final_beat_time)
    alive = watchdog.is_alive(current_time)
    if alive != prev_alive:
        publish(
            "watchdog_alive" if alive else "watchdog_dead",
            message="Watchdog recovered" if alive else "Watchdog timeout",
            watchdog_state=alive,
            time_stamp=current_time,
        )
    if alive:
        for item in buffer.emit_ready():
            if isinstance(item, Packet):
                outputs.append(item)
                publish(
                    "packet_emitted",
                    seq=item.seq,
                    payload=item.payload,
                    message=f"Emitted seq {item.seq}",
                    time_stamp=current_time,
                )
            else:
                outputs.append(item)
                publish(
                    "packet_missing",
                    seq=item[1],
                    message=f"Gap confirmed seq {item[1]}",
                    time_stamp=current_time,
                )
    else:
        watchdog_triggered = True

    return SimulationResult(
        config=config,
        stats=buffer.stats,
        outputs=outputs,
        total_packets=len(packets),
        watchdog_triggered=watchdog_triggered,
        final_time=current_time,
    )


def _build_packet_stream(config: SimulationConfig, rng: random.Random) -> List[Packet]:
    """Create a packet stream with deterministic loss, duplication, and reordering.

    The helper starts from an in-order list of packets with rich autonomy-themed
    payloads, then applies three independent stochastic passes: neighbor swaps
    (reordering), packet drops, and duplicate insertions. Using a dedicated
    :class:`random.Random` seeded by the caller keeps the simulation fully
    reproducible.
    """

    base = [Packet(seq=i, payload=_generate_autonomy_payload(i)) for i in range(1, config.count + 1)]

    # Apply neighbor swaps for reordering.
    for idx in range(len(base) - 1):
        if rng.random() < config.reorder_prob:
            base[idx], base[idx + 1] = base[idx + 1], base[idx]

    # Apply loss and duplicate generation.
    stream: List[Packet] = []
    for packet in base:
        if rng.random() < config.loss_rate:
            logger.debug("Dropping packet seq=%s due to simulated loss", packet.seq)
            continue
        stream.append(packet)
        if rng.random() < config.dup_rate:
            logger.debug("Duplicating packet seq=%s", packet.seq)
            stream.append(packet)

    return stream


def _generate_autonomy_payload(seq: int) -> str:
    """Generate a deterministic payload themed around autonomous driving.

    The function cycles through six scenarios (control, perception, sensor,
    localization, planner, system) so that emitted packets look like realistic
    telemetry while remaining deterministic for tests.
    """

    lane_offset = ((seq * 3) % 80 - 40) / 10  # meters left/right of lane center
    velocity = ((seq * 7) % 240) / 10  # m/s
    obstacle_id = seq % 17
    confidence = 0.5 + ((seq * 11) % 50) / 100
    battery = 60 + (seq % 40)
    steering = ((seq * 5) % 50 - 25) / 10

    scenario = seq % 6
    if scenario == 0:
        return (
            f"control: seq={seq} steering={steering:+.1f}deg throttle={min(velocity / 33, 1.0):.2f}"
        )
    if scenario == 1:
        return (
            f"perception: seq={seq} obstacle_id={obstacle_id} confidence={confidence:.2f}"
        )
    if scenario == 2:
        return (
            f"sensor: seq={seq} lidar_points=120k ego_velocity={velocity:.1f}mps"
        )
    if scenario == 3:
        return (
            f"localization: seq={seq} lane_offset={lane_offset:+.1f}m heading_shift={steering:+.1f}deg"
        )
    if scenario == 4:
        return (
            f"planner: seq={seq} target_speed={velocity:.1f}mps next_wp=({seq % 5},{(seq + 2) % 5})"
        )
    return f"system: seq={seq} battery={battery}% compute_load={(50 + seq % 30)}%"


def _deliver_heartbeats(
    watchdog: Watchdog,
    current_time: float,
    next_heartbeat_time: float,
    skip_start: float,
    skip_end: float,
    publish: Callable[..., None],
) -> float:
    """Advance heartbeat state and emit events until caught up with ``current_time``."""

    while next_heartbeat_time <= current_time:
        if not (skip_start <= next_heartbeat_time < skip_end):
            watchdog.beat(next_heartbeat_time)
            publish(
                "watchdog_beat",
                message="Heartbeat",
                watchdog_state=True,
                time_stamp=next_heartbeat_time,
            )
        else:
            publish(
                "heartbeat_skipped",
                message="Heartbeat skipped",
                time_stamp=next_heartbeat_time,
            )
        next_heartbeat_time += HEARTBEAT_INTERVAL
    return next_heartbeat_time


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=DEFAULT_CONFIG.count)
    parser.add_argument("--loss-rate", type=float, default=DEFAULT_CONFIG.loss_rate)
    parser.add_argument("--dup-rate", type=float, default=DEFAULT_CONFIG.dup_rate)
    parser.add_argument(
        "--reorder-prob", type=float, default=DEFAULT_CONFIG.reorder_prob
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_CONFIG.seed)
    parser.add_argument(
        "--gap-confirm-threshold",
        type=int,
        default=DEFAULT_CONFIG.gap_confirm_threshold,
    )
    parser.add_argument("--timeout-s", type=float, default=DEFAULT_CONFIG.timeout_s)
    parser.add_argument(
        "--heartbeat-skip-seconds",
        type=float,
        default=DEFAULT_CONFIG.heartbeat_skip_seconds,
    )
    parser.add_argument("--max-buffer", type=int, default=DEFAULT_CONFIG.max_buffer)
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose logging for debugging",
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="Render a live ASCII dashboard during the simulation",
    )
    parser.add_argument(
        "--live-history",
        type=int,
        default=8,
        help="Number of recent events to display in live mode",
    )
    parser.add_argument(
        "--live-refresh",
        type=float,
        default=0.2,
        help="Seconds between live dashboard refreshes",
    )
    parser.add_argument(
        "--live-sleep",
        type=float,
        default=1.0,
        help="Scale factor for pacing in live mode (0 disables sleeping)",
    )
    parser.add_argument(
        "--json-log",
        type=Path,
        help="Optional path to write a structured JSON log (config, stats, events)",
    )
    parser.add_argument(
        "--text-log",
        type=Path,
        help="Optional path to write a human-readable log file",
    )
    return parser


def _configure_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)

    config = SimulationConfig(
        count=args.count,
        loss_rate=args.loss_rate,
        dup_rate=args.dup_rate,
        reorder_prob=args.reorder_prob,
        seed=args.seed,
        gap_confirm_threshold=args.gap_confirm_threshold,
        timeout_s=args.timeout_s,
        heartbeat_skip_seconds=args.heartbeat_skip_seconds,
        max_buffer=args.max_buffer,
    )

    _configure_logging(args.verbose)
    renderer: RealtimeRenderer | None = None
    tick_sleep: Callable[[float], None] | None = None
    if args.live:
        renderer = RealtimeRenderer(
            config,
            history=max(1, args.live_history),
            refresh_interval=max(args.live_refresh, 0.05),
        )
        tick_sleep = _make_tick_scheduler(args.live_sleep)
    else:
        default_sleep = parser.get_default("live_sleep")
        if args.live_sleep != default_sleep:
            # When the user requests pacing without the dashboard, reuse the
            # same scheduler so batch scripts can slow the simulation without
            # drawing the live UI.
            tick_sleep = _make_tick_scheduler(args.live_sleep)

    capture_events = bool(args.json_log or args.text_log)
    events: List[SimulationEvent] = []

    def _handle_event(event: SimulationEvent) -> None:
        if renderer is not None:
            renderer.handle_event(event)
        if capture_events:
            events.append(event)

    event_callback = _handle_event if (renderer is not None or capture_events) else None

    result = run_simulation(
        config,
        on_event=event_callback,
        tick_sleep=tick_sleep,
    )

    if renderer is not None:
        renderer.finalize(result)
        print()

    summary_lines = format_summary_lines(result)
    for line in summary_lines:
        print(line)

    if args.json_log:
        write_json_log(args.json_log, result, events)
    if args.text_log:
        write_text_log(args.text_log, summary_lines, result, events)


if __name__ == "__main__":
    main()
