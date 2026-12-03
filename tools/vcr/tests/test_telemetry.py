from __future__ import annotations

import json
import subprocess
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ninfer_vcr.telemetry import METRIC_FIELDS, TelemetryCollector, TelemetryError, parse_nvidia_smi


CSV = ('GPU-test-4090, 0, "NVIDIA GeForce RTX 4090, test fixture", 0, 32768, 49152, 42, 111.75, 450, 2520\n'
       'GPU-test-5070, 1, NVIDIA GeForce RTX 5070 Ti, 7, 1536, 16384, 36, 27.50, 300, 900\n')


def completed(stdout=CSV, returncode=0, stderr=""):
    return subprocess.CompletedProcess(["test-nvidia-smi"], returncode, stdout=stdout, stderr=stderr)


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class TelemetryParserTests(unittest.TestCase):
    def test_two_devices_quoted_csv_zero_and_48_gib_memory(self):
        devices = parse_nvidia_smi(CSV)
        self.assertEqual([d["uuid"] for d in devices], ["GPU-test-4090", "GPU-test-5070"])
        self.assertEqual(devices[0]["name"], "NVIDIA GeForce RTX 4090, test fixture")
        self.assertEqual(devices[0]["memory_total_mib"], 49152)
        self.assertEqual(devices[0]["utilization_percent"], 0)
        self.assertEqual(devices[0]["power_w"], 111.75)
        self.assertEqual(devices[1]["memory_total_mib"], 16384)

    def test_unsupported_metrics_are_null_not_idle_zero(self):
        text = "GPU-a, 0, NVIDIA GPU, N/A, [Not Supported], Not Supported, [N/A], N/A, N/A, N/A\n"
        device = parse_nvidia_smi(text)[0]
        self.assertTrue(all(device[field] is None for field in METRIC_FIELDS))
        self.assertIsNone(json.loads(json.dumps(device))["utilization_percent"])

    def test_reordered_inventory_keeps_uuid_identity(self):
        first = parse_nvidia_smi(CSV)
        reverse = (CSV.splitlines()[1].replace("GPU-test-5070, 1,", "GPU-test-5070, 0,") + "\n" +
                   CSV.splitlines()[0].replace("GPU-test-4090, 0,", "GPU-test-4090, 1,") + "\n")
        second = parse_nvidia_smi(reverse)
        self.assertEqual([d["uuid"] for d in first], [d["uuid"] for d in second])
        self.assertEqual([d["memory_total_mib"] for d in first], [d["memory_total_mib"] for d in second])
        self.assertEqual([d["index"] for d in second], [1, 0])

    def test_malformed_rows_reject_whole_sample(self):
        invalid = [
            "GPU-a, 0, missing columns\n",
            'GPU-a, 0, "unterminated\n',
            CSV.replace(", 111.75,", ", nan,"),
            CSV.replace(", 111.75,", ", inf,"),
            CSV.replace(", 111.75,", ", -1,"),
            CSV.replace(", 0, 32768,", ", 101, 32768,"),
            CSV.replace("GPU-test-5070", "GPU-test-4090"),
            CSV.replace("GPU-test-5070, 1,", "GPU-test-5070, 0,"),
            CSV.replace("GPU-test-4090, 0,", "N/A, 0,"),
        ]
        for value in invalid:
            with self.subTest(value=value), self.assertRaises(TelemetryError):
                parse_nvidia_smi(value)
        self.assertEqual(parse_nvidia_smi("\n\n"), [])


class TelemetryCollectorTests(unittest.TestCase):
    def test_disabled_mode_never_calls_the_adapter(self):
        runner = Mock(side_effect=AssertionError("off mode must not launch a command"))
        collector = TelemetryCollector("off", runner=runner)
        collector.start()
        collector.poll_once()
        collector.close()
        snapshot = collector.snapshot()
        self.assertEqual(snapshot["state"], "disabled")
        self.assertEqual(snapshot["mode"], "off")
        self.assertEqual(snapshot["devices"], [])
        self.assertEqual(snapshot["history"], [])
        runner.assert_not_called()

    def test_failure_leaves_stale_values_and_a_gap_then_recovers(self):
        clock = Clock()
        runner = Mock(side_effect=[completed(), completed(returncode=9, stderr="Failed to initialize NVML"),
                                   completed(CSV.replace(", 111.75,", ", 120.00,"))])
        collector = TelemetryCollector("auto", runner=runner, clock=clock, monotonic=clock)
        collector.poll_once()
        first = collector.snapshot()
        self.assertEqual((first["state"], first["stale"], first["simulated"]), ("ok", False, False))
        clock.now += 1
        collector.poll_once()
        failed = collector.snapshot()
        self.assertEqual(failed["state"], "error")
        self.assertTrue(failed["stale"])
        self.assertEqual(failed["sampled_at_unix_ms"], first["sampled_at_unix_ms"])
        self.assertEqual(failed["devices"], first["devices"])
        self.assertIn("Failed to initialize NVML", failed["error"])
        self.assertEqual(failed["history"][-1]["devices"], [])
        self.assertFalse(failed["history"][-1]["valid"])
        clock.now += 1
        collector.poll_once()
        recovered = collector.snapshot()
        self.assertEqual((recovered["state"], recovered["stale"], recovered["error"]), ("ok", False, None))
        self.assertEqual(recovered["devices"][0]["power_w"], 120)
        self.assertEqual([s["valid"] for s in recovered["history"]], [True, False, True])

    def test_unavailable_timeout_and_malformed_outputs_never_become_measurements(self):
        cases = [
            (FileNotFoundError(), "unavailable", "not found"),
            (PermissionError("permission denied"), "error", "permission denied"),
            (subprocess.TimeoutExpired("nvidia-smi", 2), "error", "timed out"),
            (completed(returncode=9, stderr="NVIDIA driver is not loaded"), "error", "driver is not loaded"),
            (completed(returncode=12, stderr="NVML library not found"), "error", "NVML library"),
            (completed(""), "unavailable", "No NVIDIA GPUs"),
            (completed("broken row"), "error", "columns"),
        ]
        for outcome, state, message in cases:
            with self.subTest(outcome=outcome):
                runner = Mock(side_effect=outcome) if isinstance(outcome, Exception) else Mock(return_value=outcome)
                collector = TelemetryCollector("auto", runner=runner)
                collector.poll_once()
                snapshot = collector.snapshot()
                self.assertEqual(snapshot["state"], state)
                self.assertIn(message, snapshot["error"])
                self.assertEqual(snapshot["devices"], [])
                self.assertIsNone(snapshot["sampled_at_unix_ms"])
                self.assertFalse(snapshot["history"][-1]["valid"])
                self.assertFalse(snapshot["simulated"])

    def test_old_success_becomes_stale_without_a_fresh_poll(self):
        clock = Clock()
        collector = TelemetryCollector("auto", runner=Mock(return_value=completed()), clock=clock, monotonic=clock)
        collector.poll_once()
        clock.now += 3.01
        snapshot = collector.snapshot()
        self.assertTrue(snapshot["stale"])
        self.assertGreater(snapshot["age_ms"], 3000)
        self.assertEqual(snapshot["state"], "ok")

    def test_history_and_snapshot_are_bounded_and_detached(self):
        clock = Clock()
        collector = TelemetryCollector("auto", runner=Mock(return_value=completed()), clock=clock, monotonic=clock)
        for _ in range(130):
            collector.poll_once()
            clock.now += 1
        snapshot = collector.snapshot()
        self.assertEqual(len(snapshot["history"]), 120)
        self.assertEqual(snapshot["history"][0]["ts_unix_ms"], 1_010_000)
        snapshot["devices"][0]["power_w"] = -1
        snapshot["history"][0]["devices"][0]["memory_total_mib"] = -1
        fresh = collector.snapshot()
        self.assertEqual(fresh["devices"][0]["power_w"], 111.75)
        self.assertEqual(fresh["history"][0]["devices"][0]["memory_total_mib"], 49152)

    def test_simulated_provider_is_explicit_and_does_not_launch_a_command(self):
        clock = Clock()
        runner = Mock(side_effect=AssertionError("simulation must not launch nvidia-smi"))
        collector = TelemetryCollector("simulated", runner=runner, clock=clock, monotonic=clock)
        collector.poll_once()
        first = collector.snapshot()
        clock.now += 8
        collector.poll_once()
        second = collector.snapshot()
        self.assertTrue(second["simulated"])
        self.assertEqual(second["mode"], "simulated")
        self.assertTrue(all(d["uuid"].startswith("SIMULATED-") for d in second["devices"]))
        self.assertEqual([d["memory_total_mib"] for d in second["devices"]], [49152, 16384])
        self.assertNotEqual(first["devices"][0]["utilization_percent"], second["devices"][0]["utilization_percent"])
        json.dumps(second, allow_nan=False)
        runner.assert_not_called()

    def test_subprocess_adapter_query_contract_and_background_lifecycle(self):
        fixture = Path(__file__).with_name("fixtures") / "nvidia_smi_fixture.py"
        collector = TelemetryCollector("auto", command=[sys.executable, str(fixture)], interval=0.05)
        collector.start()
        collector.start()
        try:
            deadline = time.monotonic() + 3
            while collector.snapshot()["state"] != "ok" and time.monotonic() < deadline:
                time.sleep(0.01)
            snapshot = collector.snapshot()
            self.assertEqual(snapshot["state"], "ok", snapshot)
            self.assertFalse(snapshot["simulated"])
            self.assertEqual(snapshot["devices"][0]["memory_total_mib"], 49152)
            self.assertEqual(snapshot["devices"][1]["power_w"], 27.5)
        finally:
            collector.close()
        before = collector.snapshot()
        collector.close()
        collector.poll_once()
        self.assertEqual(before["history"], collector.snapshot()["history"])

    def test_command_is_narrow_non_shell_and_time_bounded(self):
        runner = Mock(return_value=completed())
        collector = TelemetryCollector("auto", command="/path with spaces/nvidia-smi", runner=runner)
        collector.poll_once()
        args, kwargs = runner.call_args
        self.assertEqual(args[0][0], "/path with spaces/nvidia-smi")
        self.assertEqual(args[0][-1], "--format=csv,noheader,nounits")
        self.assertFalse(kwargs["shell"])
        self.assertEqual(kwargs["timeout"], 2)
        self.assertFalse(kwargs["check"])


if __name__ == "__main__":
    unittest.main()
