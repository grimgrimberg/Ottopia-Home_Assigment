# Copilot Prompt — Ottopia Real‑Time Data Handler (Python)

**Goal**  
Generate a clean, minimal Python project that simulates a real‑time data handler under imperfect network conditions: packet reordering, loss, duplicates, and a heartbeat watchdog that gates output when liveness is lost.

**Project skeleton to create**

```
ottopia_assignment/
  src/
    packet_buffer.py
    watchdog.py
    main.py
  tests/
    test_packet_buffer.py
    test_watchdog.py
  README.md
  requirements.txt
  pyproject.toml    # optional but preferred for tooling
```

**Functional requirements**

1) **Packet Reordering Buffer**
- Input packets: `{ "seq": int, "payload": str }`.
- Emit in **strictly increasing** `seq` order.
- Drop packets with `seq <= last_emitted_seq`.
- Detect **missing** packets and emit a sentinel for each gap when enough evidence accumulates (configurable threshold).
- Track stats: `received`, `emitted`, `dropped`, `missing`, `duplicates` (count duplicates under `dropped`).

2) **Heartbeat Watchdog**
- API:
  ```python
  class Watchdog:
      def __init__(self, timeout_s: float): ...
      def beat(self, now_s: float): ...
      def is_alive(self, now_s: float) -> bool: ...
  ```
- `is_alive(now)` → `False` iff `(now - last_beat) > timeout_s`.
- **If not alive, the system must not emit packets** until a new `beat` is received.

3) **Main Simulation**
- Generate `X` packets with: random neighbor swaps (reorder), simulated loss, and occasional duplicates (all rates configurable; deterministic with a `seed`).
- Heartbeats every 1s but skip a long-enough window once to trip the watchdog; resume later.
- Stream through buffer + watchdog and print a summary, e.g.:
  ```
  Packets received: 50
  Emitted: 47
  Dropped: 2
  Missing: 1
  Watchdog triggered: Yes
  ```

4) **Tests (pytest)**
- Reordering: input `[3, 1, 2]` → emits `1, 2, 3`.
- Missing detection for a skipped `seq` (deterministic threshold).
- Watchdog `False` after timeout, `True` after new beat.

**APIs & signatures to implement**

```python
from dataclasses import dataclass
from typing import Iterable, Optional, Union, NamedTuple, Dict, List, Tuple

class Packet(NamedTuple):
    seq: int
    payload: str

@dataclass
class BufferStats:
    received: int = 0
    emitted: int = 0
    dropped: int = 0     # includes old/duplicate
    missing: int = 0

class PacketBuffer:
    def __init__(self, gap_confirm_threshold: int = 3, max_buffer: int = 4096): ...
    def push(self, pkt: Packet) -> None: ...
    def emit_ready(self) -> Iterable[Union[Packet, Tuple[str, int]]]:
        """Yield in-order items; yield ("MISSING", seq) for each confirmed gap."""
    @property
    def stats(self) -> BufferStats: ...
```

**Constraints & quality bar**
- Python 3.10+, **type hints**, docstrings, PEP8.
- No heavy deps; only `pytest` permitted in `requirements.txt`.
- Deterministic tests: fixed seeds and simulated clocks for watchdog.
- Use `logging` (no prints) inside library code; CLI prints only in `main.py`.
- Avoid global state; prefer small, pure functions and dataclasses.

**README content Copilot should generate**
- How to install & run (venv, `pip install -r requirements.txt`, `python -m ottopia_assignment.src.main`).
- How to run tests (`pytest -q`).
- Assumptions (gap confirmation threshold, buffer size) and limitations (e.g., unbounded out-of-order delay not handled).

**Task flow for Copilot (do this in order)**
1. Scaffold files and `pyproject.toml` (optional).
2. Implement `Packet`, `BufferStats`, and `PacketBuffer` with docstrings and unit tests.
3. Implement `Watchdog` with docstrings and unit tests (use a fake clock).
4. Implement `main.py` simulator with argparse config and reproducible randomness.
5. Finalize README and ensure `pytest` passes.
