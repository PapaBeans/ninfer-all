"""Optional, independent current-host GPU telemetry; never an inference simulator.

The production adapter reads a narrow nvidia-smi CSV query without a shell. The
explicit simulated provider exists for UI demonstrations and collector tests.
Neither provider supplies scheduler phases or establishes CUDA correctness.
"""

from __future__ import annotations

import copy
import csv
import io
import math
import os
import subprocess
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from typing import Any


# NVIDIA documents --query-gpu and csv/noheader/nounits at
# https://docs.nvidia.com/deploy/nvidia-smi/index.html . Field names follow the
# CLI's --help-query-gpu contract. utilization.gpu is a sampled device-level
# percentage; it cannot identify a request, lane, prefill phase, or decode phase.
QUERY_FIELDS = (
    "uuid", "index", "name", "utilization.gpu", "memory.used", "memory.total",
    "temperature.gpu", "power.draw", "power.limit", "clocks.current.sm",
)
METRIC_FIELDS = (
    "utilization_percent", "memory_used_mib", "memory_total_mib", "temperature_c",
    "power_w", "power_limit_w", "sm_clock_mhz",
)
_UNAVAILABLE = {"n/a", "[n/a]", "not supported", "[not supported]",
                "not available", "[not available]", "unknown", "[unknown]"}


class TelemetryError(ValueError):
    """The sampling command returned a malformed or unusable observation."""


def _metric(value: str, name: str, row: int) -> float | None:
    value = value.strip()
    if value.casefold() in _UNAVAILABLE:
        return None
    try:
        number = float(value)
    except ValueError as exc:
        raise TelemetryError(f"GPU CSV row {row}: invalid {name}") from exc
    if not math.isfinite(number) or number < 0:
        raise TelemetryError(f"GPU CSV row {row}: invalid {name}")
    if name == "utilization_percent" and number > 100:
        raise TelemetryError(f"GPU CSV row {row}: utilization exceeds 100 percent")
    return number


def parse_nvidia_smi(output: str) -> list[dict[str, Any]]:
    """Parse exactly QUERY_FIELDS; unavailable measurements remain null, never zero.

    A bad row rejects the sample instead of silently presenting partial inventory.
    UUID is the stable identity; enumeration index is display metadata only.
    """
    devices: list[dict[str, Any]] = []
    seen_uuids: set[str] = set()
    seen_indices: set[int] = set()
    try:
        rows = csv.reader(io.StringIO(output), skipinitialspace=True, strict=True)
        for line, fields in enumerate(rows, 1):
            if not fields or all(not field.strip() for field in fields):
                continue
            if len(fields) != len(QUERY_FIELDS):
                raise TelemetryError(f"GPU CSV row {line}: expected {len(QUERY_FIELDS)} columns")
            uuid, index_text, name = (field.strip() for field in fields[:3])
            if not uuid or uuid.casefold() in _UNAVAILABLE or not name:
                raise TelemetryError(f"GPU CSV row {line}: missing device identity")
            try:
                index = int(index_text)
            except ValueError as exc:
                raise TelemetryError(f"GPU CSV row {line}: invalid device index") from exc
            if index < 0 or uuid in seen_uuids or index in seen_indices:
                raise TelemetryError(f"GPU CSV row {line}: duplicate or invalid device identity")
            seen_uuids.add(uuid)
            seen_indices.add(index)
            device = {"uuid": uuid, "index": index, "name": name}
            device.update({key: _metric(value, key, line)
                           for key, value in zip(METRIC_FIELDS, fields[3:])})
            devices.append(device)
    except csv.Error as exc:
        raise TelemetryError("Malformed nvidia-smi CSV") from exc
    return sorted(devices, key=lambda device: device["uuid"])


def simulated_devices(elapsed_seconds: float) -> list[dict[str, Any]]:
    """Illustrative two-device data, not measured hardware or a performance model."""
    load = (math.sin(elapsed_seconds * math.tau / 16 - math.pi / 2) + 1) / 2
    display_load = (math.sin(elapsed_seconds * math.tau / 7) + 1) / 2
    return [
        {"uuid": "SIMULATED-GPU-4090-48G", "index": 0,
         "name": "NVIDIA GeForce RTX 4090 (simulated 48 GiB)",
         "utilization_percent": round(8 + 88 * load, 1),
         "memory_used_mib": round(31_744 + 6144 * load), "memory_total_mib": 49_152,
         "temperature_c": round(35 + 27 * load, 1), "power_w": round(52 + 300 * load, 1),
         "power_limit_w": 450, "sm_clock_mhz": round(810 + 1710 * load)},
        {"uuid": "SIMULATED-GPU-5070TI-16G", "index": 1,
         "name": "NVIDIA GeForce RTX 5070 Ti (simulated 16 GiB)",
         "utilization_percent": round(2 + 16 * display_load, 1),
         "memory_used_mib": round(1536 + 512 * display_load), "memory_total_mib": 16_384,
         "temperature_c": round(32 + 6 * display_load, 1),
         "power_w": round(22 + 35 * display_load, 1), "power_limit_w": 300,
         "sm_clock_mhz": round(300 + 900 * display_load)},
    ]


class TelemetryCollector:
    """A bounded, optional sampler independent of the native trace reader.

    ``auto`` queries real nvidia-smi; it never falls back to fabricated data.
    ``off`` creates no worker or subprocess. ``simulated`` is always labeled.
    An explicit command argv prefix is accepted for a controlled subprocess test
    fixture; the public CLI normally supplies a single executable path.
    """

    def __init__(self, mode: str = "auto", command: str | os.PathLike[str] | Sequence[str] = "nvidia-smi",
                 interval: float = 1.0, *, timeout: float = 2.0, history_limit: int = 120,
                 runner: Callable[..., Any] | None = None,
                 clock: Callable[[], float] | None = None,
                 monotonic: Callable[[], float] | None = None):
        if mode not in {"auto", "off", "simulated"}:
            raise ValueError("GPU telemetry mode must be auto, off, or simulated")
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError("GPU telemetry interval must be positive and finite")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("GPU telemetry timeout must be positive and finite")
        if not isinstance(history_limit, int) or not 1 <= history_limit <= 120:
            raise ValueError("GPU telemetry history limit must be between 1 and 120")
        prefix = [os.fspath(command)] if isinstance(command, (str, os.PathLike)) else list(command)
        if not prefix or any(not isinstance(part, str) or not part for part in prefix):
            raise ValueError("GPU telemetry command must name an executable")
        self.mode = "nvidia-smi" if mode == "auto" else mode
        self.interval, self.timeout = interval, timeout
        self._command = [*prefix, "--query-gpu=" + ",".join(QUERY_FIELDS),
                         "--format=csv,noheader,nounits"]
        self._runner = runner or subprocess.run
        self._clock = clock or time.time
        self._monotonic = monotonic or time.monotonic
        self._origin = self._monotonic()
        self._lock = threading.Lock()
        self._poll_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._history: deque[dict[str, Any]] = deque(maxlen=history_limit)
        self._devices: list[dict[str, Any]] = []
        self._sampled_at: int | None = None
        self._last_attempt_at: int | None = None
        self._last_good_monotonic: float | None = None
        self._state = "disabled" if mode == "off" else "unavailable"
        self._error: str | None = None if mode == "off" else "Waiting for the first GPU sample"

    def start(self) -> None:
        with self._lock:
            if self.mode == "off" or self._thread is not None or self._stop.is_set():
                return
            self._thread = threading.Thread(target=self._run, name="ninfer-vcr-gpu", daemon=True)
            self._thread.start()

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=self.timeout + 1)

    def _run(self) -> None:
        while not self._stop.is_set():
            self.poll_once()
            if self._stop.wait(self.interval):
                break

    def poll_once(self) -> None:
        """Collect one sample; public for deterministic adapter verification."""
        if self.mode == "off" or self._stop.is_set():
            return
        with self._poll_lock:
            if self._stop.is_set():
                return
            devices: list[dict[str, Any]] | None = None
            state, error = "ok", None
            try:
                if self.mode == "simulated":
                    devices = simulated_devices(max(0, self._monotonic() - self._origin))
                else:
                    options: dict[str, Any] = {"capture_output": True, "encoding": "utf-8",
                                               "errors": "replace", "timeout": self.timeout,
                                               "check": False, "shell": False}
                    if sys.platform == "win32":
                        options["creationflags"] = subprocess.CREATE_NO_WINDOW
                    completed = self._runner(self._command, **options)
                    if completed.returncode:
                        detail = (completed.stderr or completed.stdout or "No diagnostic text").strip()
                        raise TelemetryError(f"nvidia-smi exited {completed.returncode}: {detail[:400]}")
                    devices = parse_nvidia_smi(completed.stdout)
                    if not devices:
                        state, error = "unavailable", "No NVIDIA GPUs were reported"
            except FileNotFoundError:
                state, error = "unavailable", "nvidia-smi was not found; GPU telemetry is unavailable"
            except subprocess.TimeoutExpired:
                state, error = "error", f"nvidia-smi timed out after {self.timeout:g} seconds"
            except (OSError, TelemetryError) as exc:
                state, error = "error", str(exc)[:500]
            sampled_at = int(self._clock() * 1000)
            now = self._monotonic()
            valid = state == "ok" and devices is not None
            with self._lock:
                self._state, self._error = state, error
                self._last_attempt_at = sampled_at
                if valid:
                    self._devices = devices
                    self._sampled_at, self._last_good_monotonic = sampled_at, now
                self._history.append({"ts_unix_ms": sampled_at,
                                      "devices": devices if valid else [], "valid": valid})

    def snapshot(self) -> dict[str, Any]:
        """Return JSON-safe independent data, preserving stale readings and gaps."""
        with self._lock:
            age = (None if self._last_good_monotonic is None else
                   max(0, self._monotonic() - self._last_good_monotonic) * 1000)
            stale = age is not None and (self._state != "ok" or age > max(3.0, 3 * self.interval) * 1000)
            return {"schema_version": 1, "mode": self.mode, "state": self._state,
                    "simulated": self.mode == "simulated", "sampled_at_unix_ms": self._sampled_at,
                    "last_attempt_at_unix_ms": self._last_attempt_at, "age_ms": age,
                    "stale": stale, "error": self._error,
                    "devices": copy.deepcopy(self._devices), "history": copy.deepcopy(list(self._history))}
