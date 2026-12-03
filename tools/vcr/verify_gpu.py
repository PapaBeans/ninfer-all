#!/usr/bin/env python3
"""Run reproducible acceptance against an actual built NInfer server and model.

This script does not mock inference. It requires a CUDA GPU, built server, and
explicit artifact path. It emits evidence and fails if tracing, queue contention,
correlation, lifecycle, or deterministic sequential output comparison fails.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from ninfer_vcr.trace import read_events, validate


def json_request(base: str, path: str, body=None, headers=None, timeout=600):
    data = None if body is None else json.dumps(body).encode()
    request = Request(base + path, data=data,
                      headers={"Content-Type": "application/json", **(headers or {})})
    with urlopen(request, timeout=timeout) as response:
        return json.load(response), dict(response.headers)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop_server(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return
    if os.name == "nt":
        process.send_signal(signal.CTRL_BREAK_EVENT)
    else:
        process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=60)
    except subprocess.TimeoutExpired:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
        raise RuntimeError("server required forced shutdown; capture completeness is unverified")


def request_case(base: str, case: int, mode: str) -> dict:
    # Unique nonce per case, identical between baseline/traced processes. This avoids
    # cross-case prefix reuse while keeping the output-comparison input identical.
    prefix = f"VCR acceptance case {mode}-{case}. "
    long_context = " ".join(f"Record {n}: amber cedar river stone." for n in range(100 + 30 * case))
    prompt = prefix + long_context + (
        "\nWrite a detailed numbered list of twenty distinct observations about these records. "
        "Use full sentences and continue until all twenty observations are complete."
    )
    body = {"model": "vcr-acceptance", "messages": [{"role": "user", "content": prompt}],
            "temperature": 0, "seed": 4217, "max_tokens": 64, "stream": False}
    external = f"{mode}-{case}"
    started = time.perf_counter()
    result, response_headers = json_request(base, "/v1/chat/completions", body,
        {"X-NInfer-Agent-Id": f"agent-{case % 3}", "X-NInfer-Request-Id": external,
         "X-NInfer-Session-Id": "vcr-gpu-acceptance", "X-NInfer-Parent-Agent-Id": "orchestrator"})
    elapsed = time.perf_counter() - started
    choices = result.get("choices", [])
    if not choices:
        raise RuntimeError(f"{external}: inference returned no choices: {result}")
    # Stable generated content/reasoning/tool results and finish semantics, not response IDs/times.
    comparable = {"choices": [{"message": c.get("message"), "finish_reason": c.get("finish_reason")}
                              for c in choices],
                  "completion_tokens": result.get("usage", {}).get("completion_tokens")}
    return {"request_id": external, "elapsed_s": elapsed, "response": comparable,
            "trace_request_header": next((v for k, v in response_headers.items()
                                          if k.lower() == "x-ninfer-trace-request-id"), None)}


def run_arm(args, name: str, output: Path, extra: list[str]) -> dict:
    port = free_port()
    command = [str(args.server.resolve()), str(args.model.resolve()),
               "--host", "127.0.0.1", "--port", str(port), "--model-id", "vcr-acceptance",
               "--max-concurrency", "2", "--max-pending-requests", "16", "--max-context", "8192",
               "--prefill-chunk", "256", *extra]
    trace = output / "gpu-trace.jsonl"
    if name == "traced":
        command += ["--scheduler-trace-jsonl", str(trace)]
    log_path = output / f"{name}-server.log"
    kwargs = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {}
    with log_path.open("wb") as log:
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, **kwargs)
        base = f"http://127.0.0.1:{port}"
        try:
            deadline = time.monotonic() + args.startup_timeout
            health = None
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"{name} server exited {process.returncode}; see {log_path}")
                try:
                    health, _ = json_request(base, "/health", timeout=2)
                    break
                except (OSError, HTTPError, URLError, ValueError):
                    time.sleep(0.2)
            if health is None:
                raise RuntimeError(f"{name} server not healthy within startup timeout; see {log_path}")
            # Sequential fixed-input comparisons avoid introducing a different batch
            # composition as a confounder in the on/off output equality check.
            sequential = [request_case(base, n, "sequential") for n in range(3)]
            # Six clients contend for two lanes. No invented sleeps in the native scheduler.
            barrier = __import__("threading").Barrier(6)
            def concurrent_case(n):
                barrier.wait(timeout=30)
                return request_case(base, n, "concurrent")
            started = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                parallel = list(pool.map(concurrent_case, range(6)))
            concurrent_seconds = time.perf_counter() - started
            return {"command": command, "health": health, "sequential": sequential,
                    "concurrent": parallel, "concurrent_wall_s": concurrent_seconds}
        finally:
            stop_server(process)


def acceptance(baseline: dict, traced: dict, events: list[dict]) -> dict:
    report = validate(events, require_complete=True)
    checks: dict[str, bool] = {"lossless_complete_trace": report["ok"]}
    checks["sequential_generated_output_equal"] = all(
        a["response"] == b["response"] for a, b in zip(baseline["sequential"], traced["sequential"], strict=True))
    checks["response_correlation_headers"] = all(
        x["trace_request_header"] == x["request_id"] for x in traced["sequential"] + traced["concurrent"])
    states = [e for e in events if e["type"] == "request_state"]
    checks["all_http_requests_correlated"] = {
        x["request_id"] for x in traced["sequential"] + traced["concurrent"]
    } <= {e.get("external_id") for e in states}
    checks["three_agents_observed"] = {"agent-0", "agent-1", "agent-2"} <= {e.get("agent_id") for e in states}
    checks["two_actual_lanes_observed"] = len({e["lane"] for e in states if e.get("lane", -1) >= 0}) >= 2
    checks["queue_contention_observed"] = any(
        e["type"] == "counters" and e.get("waiting", 0) > 0 and e.get("running", 0) >= 2 for e in events)
    steps = [e for e in events if e["type"] == "step_begin"]
    checks["native_prefill_observed"] = any(e["phase"] == "prefill" for e in steps)
    checks["native_decode_observed"] = any(e["phase"] == "decode" for e in steps)
    checks["batched_decode_observed"] = any(e["phase"] == "decode" and e.get("scope") == "exact"
                                           and len(e.get("members", [])) >= 2 for e in steps)
    btime, ttime = baseline["concurrent_wall_s"], traced["concurrent_wall_s"]
    return {"ok": all(checks.values()), "checks": checks, "trace_validation": report,
            "timing": {"baseline_concurrent_wall_s": btime, "traced_concurrent_wall_s": ttime,
                       "traced_over_baseline": ttime / btime,
                       "qualification": "one pair, informational only; not a throughput guarantee"}}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True, help="built ninfer-serve executable")
    parser.add_argument("--model", type=Path, required=True, help="explicit local .ninfer artifact")
    parser.add_argument("--output", type=Path, required=True, help="new evidence directory")
    parser.add_argument("--startup-timeout", type=int, default=1200)
    parser.add_argument("server_args", nargs=argparse.REMAINDER,
                        help="extra native arguments after --, e.g. -- --kv-dtype fp16 --spec none")
    args = parser.parse_args(argv)
    if not args.server.is_file() or not args.model.is_file():
        parser.error("server and model must both be existing explicit files")
    extra = args.server_args[1:] if args.server_args[:1] == ["--"] else args.server_args
    protected = {"--host", "--port", "--model-id", "--max-concurrency", "--max-pending-requests",
                 "--scheduler-trace-jsonl", "--api-key", "--admin-token"}
    if any(a.split("=", 1)[0] in protected for a in extra):
        parser.error("extra arguments cannot override the test's address, lanes, trace, model id, or credentials")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    result = {"ok": False, "verification_scope": "real GPU inference; selected model and configuration",
              "server": str(args.server.resolve()), "model": str(args.model.resolve())}
    try:
        result["baseline"] = run_arm(args, "baseline", output, extra)
        result["traced"] = run_arm(args, "traced", output, extra)
        result.update(acceptance(result["baseline"], result["traced"],
                                 list(read_events(output / "gpu-trace.jsonl"))))
    except Exception as exc:
        result["error"] = str(exc)
    (output / "gpu-acceptance.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"ok": result["ok"], "checks": result.get("checks"),
                      "error": result.get("error"), "evidence": str(output)}, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
