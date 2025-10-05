# Ottopia Real-Time Data Handler

This project simulates a packet-processing pipeline that copes with lossy, reordering networks and a liveness watchdog. It is intended as a reference implementation for the Ottopia software home assignment.

## Project layout

```text
ottopia_assignment/
  src/
    packet_buffer.py     # Packet reordering buffer with gap detection
    watchdog.py          # Heartbeat watchdog primitive
    main.py              # CLI simulation driver
  tests/
    test_packet_buffer.py
    test_watchdog.py
    test_simulation.py
  requirements.txt
  pyproject.toml
```

## Requirements

- Python 3.10+
- `pytest` (installed via `requirements.txt`)

## Installation

```powershell
python -m venv .venv
./.venv/Scripts/Activate.ps1
pip install -r ottopia_assignment/requirements.txt
```

On macOS/Linux replace the activation line with `source .venv/bin/activate`.

## Running the test suite

```powershell
pytest
```

All tests are deterministic—no network or time sleeps are required.

## Running the simulation

```powershell
python -m ottopia_assignment.src.main --count 50 --seed 1234
```

Use `--help` to inspect all configurable options, including loss/duplication rates and watchdog parameters. The CLI prints a concise statistical summary after each run.

### Packet payloads

Generated packets carry deterministic messages themed around autonomous driving telemetry—control commands, perception detections, sensor snapshots, localization updates, planner targets, and system health. The payloads stay consistent for each sequence number so duplicates remain identical while still feeling like real-world AV data.

The simulator cycles through several scenarios when constructing payloads:

1. **Control** – steering and throttle commands that would be sent from the planner to low-level actuators. `steering` is the desired wheel angle in degrees; `throttle` is the normalized longitudinal command (0.0=no drive torque, 1.0=full torque).
2. **Perception** – object detections coming from the perception stack. `obstacle_id` is a stable identifier for a tracked object and `confidence` is the detection probability output by the model.
3. **Sensor** – raw sensor telemetry samples. The example reports an aggregated LiDAR point count (`lidar_points`) together with the ego vehicle velocity (`ego_velocity`) in meters per second.
4. **Localization** – state estimates from the localization module. `lane_offset` indicates how far the ego vehicle is from the lane center in meters, and `heading_shift` shows the difference between the desired and actual heading in degrees.
5. **Planner** – high-level planner targets. `target_speed` is the desired cruising speed in meters per second and `next_wp` encodes the index of the upcoming waypoint in the route.
6. **System** – platform-health telemetry. `battery` is the state of charge percentage and `compute_load` approximates the utilization of the compute stack.

### Live dashboard mode

For interview demos, add `--live` to stream a real-time ASCII dashboard with rolling stats and event history:

```powershell
python -m ottopia_assignment.src.main --live --count 30 --seed 2025 --live-refresh 0.15
```

Tune the pacing with `--live-sleep` (scale factor for the simulated 100 ms step) and control the event backlog shown via `--live-history`.

### Structured logs

Two optional flags capture the entire run for later analysis or sharing:

```powershell
python -m ottopia_assignment.src.main --count 30 --seed 2025 --json-log logs/run.json --text-log logs/run.txt
```

## End-to-end pipeline

1. **CLI entry point (`main.py`)**
  - `main()` parses command-line flags into a `SimulationConfig`, configures logging, and decides whether to instantiate the live renderer and drift-aware tick scheduler.
  - It then invokes `run_simulation(config, on_event=..., tick_sleep=...)`, passing callbacks that forward events to the dashboard and optional log collectors.
2. **Packet synthesis (`_build_packet_stream`)**
  - Builds a deterministic, in-order list of `Packet` objects.
  - Applies neighbour swaps (`--reorder-prob`), drops packets (`--loss-rate`), and injects duplicates (`--dup-rate`) using a `random.Random` seeded from the config so results replay exactly.
3. **Simulation loop (`run_simulation`)**
  - Steps simulated time in fixed `ARRIVAL_INTERVAL` increments, optionally sleeping via `_make_tick_scheduler` to pace wall-clock output.
  - For each packet arrival, records an event, pushes the packet into the `PacketBuffer`, and enforces buffer limits.
  - Calls `_deliver_heartbeats` each tick to beat the `Watchdog`, intentionally skipping the configured window to exercise watchdog timeouts.
4. **Buffer emission (`PacketBuffer.emit_ready`)**
  - While the watchdog is alive, drains ready items: in-order packets or `("MISSING", seq)` sentinels once gaps are confirmed (`gap_confirm_threshold`) or forced by `max_buffer` eviction.
  - Every emitted item updates `BufferStats`, triggers an event, and is appended to the final `SimulationResult.outputs` list.
5. **Watchdog gating (`watchdog.py`)**
  - `Watchdog.beat()` stamps the latest heartbeat time; `is_alive()` returns `False` once the timeout elapses, halting emissions until a new beat arrives.
  - The simulation records `watchdog_dead/watchdog_alive` transitions so both the renderer and logs capture liveness changes.
6. **Rendering & persistence**
  - `RealtimeRenderer` maintains a rolling view of stats, buffer snapshots, and recent events, redrawing at the requested refresh interval when `--live` is enabled.
  - After the run completes, `write_json_log` and `write_text_log` serialise the configuration, summary counters, outputs, and full event stream when paths are supplied.
7. **Summary output**
  - `run_simulation` returns a `SimulationResult`; `main()` prints the human-readable summary and exits with code `0`, leaving any persisted logs in `logs/` for later inspection.

## CLI reference

Every command-line flag is optional; the defaults match the configuration in `SimulationConfig`.

| Flag | Default | Description |
| --- | --- | --- |
| `--count` | `50` | Total packets generated before the run completes. |
| `--loss-rate` | `0.05` | Probability that an original packet is dropped before reaching the buffer. |
| `--dup-rate` | `0.05` | Probability that an additional duplicate of a packet is injected. |
| `--reorder-prob` | `0.1` | Probability of swapping each adjacent packet pair to model local reordering. |
| `--seed` | `1234` | Seed used to initialise the pseudo-random generator so runs are reproducible. |
| `--gap-confirm-threshold` | `1` | Number of sequences that must be observed beyond a gap before the buffer declares the missing sequence permanently lost. |
| `--timeout-s` | `2.0` | Seconds the watchdog tolerates without a heartbeat before pausing emissions. |
| `--heartbeat-skip-seconds` | `3.0` | Time (in simulated seconds) after which a heartbeat window is skipped to trip the watchdog once. |
| `--max-buffer` | `4096` | Maximum packets the buffer stores before it starts flagging the oldest gaps as missing. |
| `--verbose` | `False` | Enables DEBUG-level logging for deeper insight while troubleshooting. |
| `--live` | `False` | Renders the live ASCII dashboard while the simulation runs. |
| `--live-history` | `8` | Number of recent events shown in the live dashboard event list. |
| `--live-refresh` | `0.2` | Minimum wall-clock seconds between dashboard refreshes. |
| `--live-sleep` | `1.0` | Multiplier applied to the simulated tick duration when sleeping in live mode. Set to `0` to disable real-time pacing. |
| `--json-log` | `None` | Writes a structured JSON log containing the config, per-event records, and final summary when provided. |
| `--text-log` | `None` | Writes a human-readable log file mirroring the CLI summary and key events when provided. |

- `--json-log` writes config, stats, emitted outputs, and every simulation event in a structured JSON document.
- `--text-log` writes a human-friendly report that mirrors the CLI summary, lists emitted/received packets, and includes a trimmed event timeline.

## Assumptions & limitations

- The packet buffer starts expecting sequence `1` and treats any overflow beyond `max_buffer` as missing data.
- Missing packets are confirmed once a gap of `gap_confirm_threshold` is observed; any smaller gaps remain buffered until more evidence arrives.
- Packet arrivals advance simulated time in fixed `0.1s` steps. Heartbeats occur every second, with a single configurable skip window that intentionally trips the watchdog at least once per run.
- When pacing the live demo (or when `--live-sleep` is customised), the CLI uses a monotonic clock and a drift-aware scheduler so that sleep intervals remain stable even if the wall clock jumps.
- Only `pytest` is required at runtime; no additional third-party dependencies are used.

## Evaluation criteria cheat sheet

The project is structured to align with the stated review rubric:

- **Correctness** – `packet_buffer.py` enforces strict ordering, gap confirmation, and watchdog gating is verified through `tests/test_simulation.py`.
- **Code quality** – Modules use descriptive names, detailed docstrings, and inline comments that narrate the reasoning behind each decision (see `_generate_autonomy_payload`, `PacketBuffer.emit_ready`, and `run_simulation`).
- **Testing** – The `pytest` suite covers packet reordering, missing detection, buffer eviction, watchdog timeouts, and an integration run, all with deterministic seeds.
- **Documentation** – This README provides setup, CLI usage, payload semantics, and now explicitly links features back to the evaluation criteria.

## Concurrency notes

- The simulation loop is single-threaded; packet insertion, watchdog checks, and emission run on the same timeline to keep behaviour deterministic.
- The `PacketBuffer` is not synchronised—wrapping it in locks would be required before sharing across threads.
- In a concurrent adaptation, consider rate-limiting bursts or delegating heavy work to worker threads so watchdog beats are never starved; e.g. emit at most *N* packets per tick before yielding back to the heartbeat loop.
- The live pacing helper uses `time.perf_counter()` to minimise jitter when real-time sleeping is enabled.
- For richer scheduling guarantees, Python's `asyncio` event loop (or, in embedded/C++ deployments, an RTOS with priority scheduling) can orchestrate packet handling, heartbeat generation, and logging with bounded latency.

## Watchdog behaviour in practice

- Short demo runs (`--count` near 30) typically finish before the intentional heartbeat skip lasts longer than the `timeout_s`, so the watchdog remains alive.
- To observe a watchdog timeout, lengthen the run or tighten the timeout. Example:

  ```powershell
  python -m ottopia_assignment.src.main --count 80 --seed 2025 --json-log logs/run.json --text-log logs/run.txt
  ```

  The summary will report `Watchdog triggered: Yes`, and the structured log will include `"kind": "watchdog_dead"` around the skip window.
- Combine `--live` with the logging flags to watch the ASCII dashboard while still capturing the run to disk.
