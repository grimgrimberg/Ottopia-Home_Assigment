from __future__ import annotations

"""Unit tests for :mod:`ottopia_assignment.src.packet_buffer`.

Each test isolates a specific behavior so that reviewers can quickly trace how
the buffer reacts to reordering, gaps, duplicates, and buffer eviction.
"""

from typing import List

from ottopia_assignment.src.packet_buffer import (
    MISSING_SENTINEL,
    EmitItem,
    Packet,
    PacketBuffer,
    PacketPushResult,
)


def _drain(buffer: PacketBuffer) -> List[EmitItem]:
    return list(buffer.emit_ready())


def test_reorders_packets_into_sequence() -> None:
    """Out-of-order arrivals are emitted in strictly increasing order."""
    buffer = PacketBuffer()
    outputs: List[EmitItem] = []

    assert buffer.push(Packet(3, "p3")) is PacketPushResult.STORED
    outputs.extend(_drain(buffer))
    assert buffer.push(Packet(1, "p1")) is PacketPushResult.STORED
    outputs.extend(_drain(buffer))
    assert buffer.push(Packet(2, "p2")) is PacketPushResult.STORED
    outputs.extend(_drain(buffer))

    emitted_sequences = [item.seq for item in outputs if isinstance(item, Packet)]
    assert emitted_sequences == [1, 2, 3]
    assert buffer.stats.received == 3
    assert buffer.stats.emitted == 3
    assert buffer.stats.dropped == 0
    assert buffer.stats.missing == 0


def test_missing_detected_when_threshold_reached() -> None:
    """Missing markers appear once enough higher sequence numbers arrive."""
    buffer = PacketBuffer(gap_confirm_threshold=2)

    assert buffer.push(Packet(1, "a")) is PacketPushResult.STORED
    emitted = _drain(buffer)
    assert [item.seq for item in emitted if isinstance(item, Packet)] == [1]

    assert buffer.push(Packet(4, "d")) is PacketPushResult.STORED
    assert buffer.push(Packet(5, "e")) is PacketPushResult.STORED
    outputs = _drain(buffer)

    missing = [item for item in outputs if not isinstance(item, Packet)]
    packets = [item.seq for item in outputs if isinstance(item, Packet)]

    assert missing == [(MISSING_SENTINEL, 2), (MISSING_SENTINEL, 3)]
    assert packets == [4, 5]
    assert buffer.stats.missing == 2


def test_duplicates_and_old_packets_are_dropped() -> None:
    """Old packets and duplicates contribute to the drop counter."""
    buffer = PacketBuffer()

    assert buffer.push(Packet(1, "a")) is PacketPushResult.STORED
    _drain(buffer)

    assert buffer.push(Packet(1, "dup")) is PacketPushResult.DROPPED_OLD  # Duplicate after emission
    assert buffer.push(Packet(1, "dup2")) is PacketPushResult.DROPPED_OLD

    assert buffer.push(Packet(2, "b")) is PacketPushResult.STORED
    assert buffer.push(Packet(2, "dup")) is PacketPushResult.DROPPED_DUPLICATE

    outputs = _drain(buffer)
    packets = [item.seq for item in outputs if isinstance(item, Packet)]

    assert packets == [2]
    assert buffer.stats.dropped == 3
    assert buffer.stats.received == 5
    assert buffer.stats.emitted == 2


def test_missing_generated_when_buffer_eviction_occurs() -> None:
    """Evicting due to ``max_buffer`` backfills gaps with missing markers."""
    buffer = PacketBuffer(max_buffer=2)

    assert buffer.push(Packet(1, "p1")) is PacketPushResult.STORED
    assert buffer.push(Packet(2, "p2")) is PacketPushResult.STORED
    assert buffer.push(Packet(3, "p3")) is PacketPushResult.STORED

    outputs = _drain(buffer)
    missing = [item for item in outputs if not isinstance(item, Packet)]
    packets = [item.seq for item in outputs if isinstance(item, Packet)]

    assert missing[0] == (MISSING_SENTINEL, 1)
    assert packets == [2, 3]
    assert buffer.stats.missing == 1


def test_snapshot_returns_buffer_view() -> None:
    """Snapshots expose the next sequence and buffered count."""
    buffer = PacketBuffer()
    assert buffer.snapshot().buffered == 0

    assert buffer.push(Packet(1, "a")) is PacketPushResult.STORED
    snap = buffer.snapshot()
    assert snap.next_seq == 1
    assert snap.last_emitted == 0
    assert snap.buffered == 1


def test_gap_confirmation_uses_highest_observed_sequence() -> None:
    """High observed sequences confirm gaps even if buffer lacks lower seqs."""
    buffer = PacketBuffer(gap_confirm_threshold=3)

    assert buffer.push(Packet(1, "p1")) is PacketPushResult.STORED
    assert [item.seq for item in _drain(buffer) if isinstance(item, Packet)] == [1]

    assert buffer.push(Packet(5, "p5")) is PacketPushResult.STORED
    assert buffer.push(Packet(6, "p6")) is PacketPushResult.STORED
    assert buffer.push(Packet(7, "p7")) is PacketPushResult.STORED

    outputs = _drain(buffer)
    missing = [item for item in outputs if not isinstance(item, Packet)]
    packets = [item.seq for item in outputs if isinstance(item, Packet)]

    assert missing == [
        (MISSING_SENTINEL, 2),
        (MISSING_SENTINEL, 3),
        (MISSING_SENTINEL, 4),
    ]
    assert packets == [5, 6, 7]
    assert buffer.stats.missing == 3
