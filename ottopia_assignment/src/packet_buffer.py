"""Packet buffering and gap detection utilities.

The :class:`PacketBuffer` reorders packets that might arrive out of order, keeps
track of statistical counters, and emits placeholder records for confirmed gaps
in the sequence. The implementation is intentionally explicit and annotated so
that each decision is easy to follow during code reviews or interviews.
"""

from __future__ import annotations

import logging
from collections import deque
from enum import Enum
from dataclasses import dataclass
from typing import Deque, Dict, Iterator, Tuple, Union
from typing import NamedTuple

logger = logging.getLogger(__name__)

MISSING_SENTINEL = "MISSING"


class Packet(NamedTuple):
    """Represents an incoming packet.

    Attributes:
        seq: Monotonic sequence number assigned by the sender.
        payload: Opaque payload carried by the packet (telemetry string).
    """

    seq: int
    payload: str


@dataclass(slots=True)
class BufferStats:
    """Aggregated statistics of buffer activity."""

    received: int = 0
    emitted: int = 0
    dropped: int = 0
    missing: int = 0


EmitItem = Union[Packet, Tuple[str, int]]


class PacketPushResult(str, Enum):
    """Enumerates the possible outcomes when pushing a packet into the buffer."""

    STORED = "stored"
    DROPPED_OLD = "dropped_old"
    DROPPED_DUPLICATE = "dropped_duplicate"


@dataclass(slots=True)
class PacketBufferSnapshot:
    """Lightweight view of the buffer state."""

    next_seq: int
    last_emitted: int
    buffered: int


class PacketBuffer:
    """Stores packets until they can be emitted in-order.

    The buffer accepts out-of-order arrivals and emits items strictly in
    increasing sequence order. When sufficient evidence indicates that a gap is
    permanent, a placeholder tuple ``("MISSING", seq)`` is emitted instead so
    that downstream consumers can advance their state machine without waiting
    forever for missing data.
    """

    def __init__(
        self,
        *,
        gap_confirm_threshold: int = 3,
        max_buffer: int = 4096,
        start_seq: int = 1,
    ) -> None:
        if gap_confirm_threshold < 1:
            raise ValueError("gap_confirm_threshold must be at least 1")
        if max_buffer < 1:
            raise ValueError("max_buffer must be at least 1")
        if start_seq < 0:
            raise ValueError("start_seq must be non-negative")

        self._gap_confirm_threshold = gap_confirm_threshold
        self._max_buffer = max_buffer
        self._next_seq = start_seq
        self._last_emitted = start_seq - 1
        # ``_buffer`` stores packets that have arrived but cannot yet be
        # emitted because earlier sequence numbers are outstanding.
        self._buffer: Dict[int, Packet] = {}
        # Missing sequence numbers that were confirmed during ``emit_ready`` but
        # need to be emitted later are queued in ``_pending_missing``.
        self._pending_missing: Deque[int] = deque()
        self._stats = BufferStats()
        # ``_max_observed`` captures the highest sequence number we have ever
        # seen. It allows the buffer to confirm gaps even if the minimal stored
        # sequence is still larger than ``next_seq``.
        self._max_observed = start_seq - 1

    def push(self, pkt: Packet) -> PacketPushResult:
        """Insert a packet into the buffer.

        Args:
            pkt: Packet to enqueue.

        Returns:
            A :class:`PacketPushResult` describing whether the packet was stored
            or dropped for being old / duplicate. The method never raises on
            routine control flow so that callers can simply inspect the return
            value.
        """

        self._stats.received += 1
        if pkt.seq <= self._last_emitted:
            logger.debug("Dropping packet seq=%s older than last emitted", pkt.seq)
            self._stats.dropped += 1
            return PacketPushResult.DROPPED_OLD

        if pkt.seq in self._buffer:
            logger.debug("Dropping duplicate packet seq=%s", pkt.seq)
            self._stats.dropped += 1
            return PacketPushResult.DROPPED_DUPLICATE

        self._buffer[pkt.seq] = pkt
        if pkt.seq > self._max_observed:
            self._max_observed = pkt.seq
        self._enforce_max_buffer()
        return PacketPushResult.STORED

    def emit_ready(self) -> Iterator[EmitItem]:
        """Yield all packets and missing markers that are ready to flush.

        The generator first drains any pending ``("MISSING", seq)`` markers,
        then repeatedly emits the next sequential packet if it has arrived. When
        sufficient evidence of a gap accumulates (controlled by
        ``gap_confirm_threshold``), the gap is emitted as a marker to unblock
        progress. Iteration stops as soon as the next sequential packet is still
        unknown and there is not enough evidence to declare it missing yet.
        """

        yield from self._emit_pending_missing()

        while True:
            packet = self._buffer.pop(self._next_seq, None)
            if packet is not None:
                logger.debug("Emitting packet seq=%s", packet.seq)
                self._stats.emitted += 1
                self._last_emitted = packet.seq
                self._next_seq += 1
                yield packet
                yield from self._emit_pending_missing()
                continue

            gap_evidence = self._max_observed - self._next_seq
            if gap_evidence >= self._gap_confirm_threshold:
                logger.debug(
                    "Confirming gap at seq=%s based on observed max %s",
                    self._next_seq,
                    self._max_observed,
                )
                yield self._emit_missing(self._next_seq)
                yield from self._emit_pending_missing()
                continue

            if not self._buffer:
                break

            break

    def has_pending(self) -> bool:
        """Return whether the buffer has packets or missing markers waiting."""

        return bool(self._buffer or self._pending_missing)

    @property
    def stats(self) -> BufferStats:
        """Statistics collected since construction."""

        return self._stats

    @property
    def last_emitted(self) -> int:
        """Sequence number of the last emitted item."""

        return self._last_emitted

    def snapshot(self) -> PacketBufferSnapshot:
        """Return a read-only snapshot of the current buffer state."""

        return PacketBufferSnapshot(
            next_seq=self._next_seq,
            last_emitted=self._last_emitted,
            buffered=len(self._buffer),
        )

    def _emit_pending_missing(self) -> Iterator[EmitItem]:
        """Emit all missing markers that are already queued up."""
        while self._pending_missing and self._pending_missing[0] == self._next_seq:
            seq = self._pending_missing.popleft()
            logger.debug("Emitting pending missing seq=%s", seq)
            yield self._emit_missing(seq)

    def _emit_missing(self, seq: int) -> Tuple[str, int]:
        """Return a missing sentinel for ``seq`` and advance counters."""
        self._stats.missing += 1
        self._last_emitted = seq
        self._next_seq = seq + 1
        return (MISSING_SENTINEL, seq)

    def _enforce_max_buffer(self) -> None:
        """Prevent unbounded growth by confirming oldest gaps as missing."""
        while len(self._buffer) > self._max_buffer:
            oldest_seq = min(self._buffer)
            logger.warning(
                "Buffer full; treating seq=%s as missing to free capacity", oldest_seq
            )
            self._buffer.pop(oldest_seq)
            self._pending_missing.append(oldest_seq)
