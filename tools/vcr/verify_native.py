#!/usr/bin/env python3
"""Reproduce CPU-native scheduler/recorder/export checks. No GPU proof is claimed.

Requires Python 3.11+, a C++20 GCC-compatible compiler and genuine NVTX headers.
--syntax and --serving also require genuine CUDA headers; --include can name split includes.
No dependencies or executable binaries are downloaded by this verifier.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time


def run(command: list[str], cwd: Path, log: Path) -> str:
    result = subprocess.run(command, cwd=cwd, capture_output=True, text=True)
    log.write_text("COMMAND: " + repr(command) + "\n\nSTDOUT:\n" + result.stdout
                   + "\nSTDERR:\n" + result.stderr, encoding="utf-8")
    if result.returncode:
        raise RuntimeError(f"command failed ({result.returncode}); see {log}: "
                           + result.stderr[-4000:] + result.stdout[-1000:])
    return result.stdout


def compare_membership(trace: Path) -> dict:
    rows = [json.loads(line) for line in trace.read_text(encoding="utf-8").splitlines() if line]
    expected = json.loads(Path(str(trace) + ".expected.json").read_text(encoding="utf-8"))
    observed = [r for r in rows if r["type"] == "step_begin"]
    assert len(observed) == len(expected["steps"]), "native recorder lost or invented scheduler steps"
    for actual, chosen in zip(observed, expected["steps"]):
        engine = actual["engine_id"]
        assert actual["step_id"] == f"{engine}:{chosen['step']}"
        assert actual["phase"] == chosen["phase"]
        assert actual["scope"] == "exact"
        assert actual["members"] == [
            {"request_id": f"{engine}:{m['request_id']}", "lane": m["lane"]}
            for m in chosen["members"]
        ], "trace batch membership differs from production Scheduler selection"
    states = [r for r in rows if r["type"] == "request_state"]
    terminal = {r["external_id"]: r["state"] for r in states
                if r["state"] in {"completed", "cancelled", "error"}}
    scenario = expected.get("scenario")
    lanes = scenario["lanes"] if scenario else 2
    if scenario:
        count = scenario["requests"]
        assert terminal == {f"http-{i}": "completed" for i in range(1, count + 1)}
        assert all(r["success"] for r in rows if r["type"] == "step_end")
        # Independent arithmetic from the declared workload inputs, checked against the
        # serialized output. Repeated lane reuse cannot lose, double-count or reassign tokens.
        assert sum(r.get("prompt_tokens", 0) for r in rows if r["type"] == "step_end") == \
            sum((i % 3 + 1) * 4 for i in range(1, count + 1))
        assert sum(r.get("generated_tokens", 0) for r in rows if r["type"] == "step_end") == \
            sum(lanes * 8 + 6 + i % 4 for i in range(1, count + 1))
    else:
        assert terminal == {"http-1": "completed", "http-2": "cancelled", "http-3": "completed",
                            "http-4": "cancelled", "http-5": "error"}
        assert not any(r["external_id"] == "http-4" and r["lane"] >= 0 for r in states), \
            "queued cancellation acquired an execution lane"
        assert any(r["type"] == "step_end" and not r["success"] for r in rows)
    assert any(r["type"] == "counters" and r["waiting"] > 0 and r["running"] == lanes for r in rows)
    assert not any(r["type"] == "loss" for r in rows), "integration capture contains event loss"
    assert any(len(r["members"]) == lanes for r in observed), "no full-width decode batch was observed"
    return {"selected_steps": len(observed), "requests": len(terminal),
            "scope": expected["scope"], "result": "passed"}


def check_perfetto(binary: str, exported: Path, output: Path, repo: Path, *,
                   requests: int = 5, lanes: int = 2, execution_tracks: int = 4,
                   cancelled: int = 2) -> dict:
    # Read actual imported SQL tables, rather than testing only the input JSON document.
    query = f"""
    SELECT
      (SELECT count(*) FROM slice WHERE ts < 0 OR dur < 0) AS negative_intervals,
      (SELECT count(*) FROM slice WHERE name = 'queued') AS queued_slices,
      (SELECT count(*) FROM slice WHERE name = 'decode B{lanes}') AS batched_decode_slices,
      (SELECT count(*) FROM slice WHERE name = 'prefill B1') AS prefill_slices,
      (SELECT count(*) FROM slice WHERE name = 'cancelled') AS cancelled_requests,
      (SELECT count(*) FROM thread t JOIN process p USING(upid)
          WHERE p.name LIKE 'Request states%') AS request_state_tracks,
      (SELECT count(*) FROM thread t JOIN process p USING(upid)
          WHERE p.name LIKE 'Request execution%') AS request_execution_tracks,
      (SELECT count(*) FROM thread t JOIN process p USING(upid)
          WHERE p.name LIKE 'Lane occupancy%' AND t.name LIKE 'Lane %') AS lane_tracks,
      (SELECT coalesce(sum(value),0) FROM stats
          WHERE severity IN ('error','data_loss')) AS import_errors
    """
    raw = run([binary, "-Q", query, str(exported)], repo, output / "perfetto-import.log")
    result = list(csv.DictReader(io.StringIO(raw)))
    assert len(result) == 1, f"unexpected Perfetto SQL response: {raw}"
    counts = {key: int(value) for key, value in result[0].items()}
    assert counts["negative_intervals"] == 0, counts
    assert counts["import_errors"] == 0, counts
    assert counts["queued_slices"] == requests, counts
    assert counts["cancelled_requests"] == cancelled, counts
    assert counts["batched_decode_slices"] > 0 and counts["prefill_slices"] > 0, counts
    assert counts["request_state_tracks"] == requests, counts
    assert counts["request_execution_tracks"] == execution_tracks and counts["lane_tracks"] == lanes, counts
    return {"result": "passed", "imported": counts}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cxx", default="g++")
    parser.add_argument("--include", type=Path, action="append", default=[],
                        help="additional genuine SDK/header include directory; repeatable")
    parser.add_argument("--output", type=Path, default=Path("build/vcr-host-verification"))
    parser.add_argument("--syntax", action="store_true",
                        help="compile all six family cores and touched serving sources for syntax")
    parser.add_argument("--serving", action="store_true", help="build and run existing serving host tests")
    parser.add_argument("--cmake", default="cmake", help="CMake for genuine launcher build-id generation")
    parser.add_argument("--trace-processor", help="path to actual Perfetto trace_processor_shell")
    args = parser.parse_args()
    if sys.version_info < (3, 11):
        parser.error("Python 3.11 or newer is required")
    repo = Path(__file__).resolve().parents[2]
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if not shutil.which(args.cxx):
        parser.error(f"C++ compiler not found: {args.cxx}")
    includes = [repo / p for p in ("include", "src", "third_party", "third_party/xgrammar/include",
                                  "third_party/spdlog/include", "third_party/cpp-httplib")]
    includes += [p.resolve() for p in args.include]
    for name in ("CUDA_PATH", "CUDA_HOME"):
        if os.environ.get(name):
            includes.append(Path(os.environ[name]) / "include")
    if Path("/usr/local/cuda/include").is_dir():
        includes.append(Path("/usr/local/cuda/include"))
    flags = [args.cxx, "-std=c++20", "-pthread", *[f"-I{p}" for p in includes]]
    report: dict = {"scope": "host integration and optional C++ syntax/Perfetto import; no GPU inference",
                    "python": sys.version, "checks": {},
                    "not_run": ["CUDA inference", "model output equivalence", "GPU overhead",
                                "Windows/MSVC", "full linked ninfer-serve build"]}
    started = time.monotonic()
    try:
        report["compiler"] = run([args.cxx, "--version"], repo, output / "compiler.log").splitlines()[0]
        report["ninfer_base_commit"] = run(["git", "rev-parse", "HEAD"], repo,
                                             output / "revision.log").strip()
        tests = {
            "scheduler_trace": ["tests/test_scheduler_trace.cpp", "src/runtime/engine/scheduler_trace.cpp"],
            "scheduler_trace_integration": ["tests/test_scheduler_trace_integration.cpp",
                                            "src/runtime/engine/scheduler_trace.cpp",
                                            "src/runtime/engine/admission_policy.cpp"],
        }
        if args.serving:
            tests["http_transport"] = ["tests/test_http_transport.cpp", "src/serve/http_transport.cpp",
                                       "src/serve/request_validation.cpp", "src/runtime/engine/public_types.cpp"]
            tests["serve_options"] = ["tests/test_serve_options.cpp", "src/serve/serve_options.cpp",
                                      "src/serve/generation_service.cpp", "src/serve/translate.cpp",
                                      "src/product/launch_config/launch_config.cpp",
                                      "src/runtime/contract/sampling.cpp", "src/runtime/engine/public_types.cpp",
                                      "src/product/logging/logging.cpp", "src/product/prompt_input/prompt_input.cpp"]
        for name, sources in tests.items():
            binary = output / name
            host_flags = ["-ffunction-sections", "-fdata-sections", "-Wl,--gc-sections",
                          f'-DNINFER_SOURCE_DIR="{repo}"'] if name in {"http_transport", "serve_options"} else []
            run([*flags, "-O1", *host_flags, *sources, "-o", str(binary)], repo, output / f"{name}-build.log")
            invocation = [str(binary)]
            if name.endswith("integration"):
                trace = output / "scheduler-integration.jsonl"
                trace.unlink(missing_ok=True)
                invocation.append(str(trace))
            result = run(invocation, output, output / f"{name}.log")
            report["checks"][name] = {"result": "passed", "summary": result.strip()}
            print(f"passed: {name}", flush=True)
        trace = output / "scheduler-integration.jsonl"
        report["checks"]["trace_matches_scheduler_membership"] = compare_membership(trace)
        cli = repo / "tools/vcr/ninfer-vcr.py"
        report["checks"]["native_capture_validation"] = json.loads(run(
            [sys.executable, str(cli), "validate", str(trace), "--complete"], repo,
            output / "validate.log"))
        exported = output / "scheduler-integration.perfetto.json"
        run([sys.executable, str(cli), "export", str(trace), "-o", str(exported)], repo,
            output / "export.log")
        if args.trace_processor:
            report["checks"]["actual_perfetto_import"] = check_perfetto(
                args.trace_processor, exported, output, repo)
            print("passed: actual Perfetto import and SQL assertions", flush=True)
        else:
            report["not_run"].append("actual Perfetto import (supply --trace-processor)")
        matrix = json.loads(Path(str(trace) + ".matrix.json").read_text(encoding="utf-8"))
        assert matrix["synthetic"] is True
        matrix_results = []
        for scenario in matrix["scenarios"]:
            lanes = scenario["lanes"]
            fixture = Path(str(trace) + f".lanes-{lanes}.jsonl")
            scenario_output = output / f"lanes-{lanes}"
            scenario_output.mkdir(exist_ok=True)
            result = {"scenario": scenario, "membership": compare_membership(fixture)}
            result["validation"] = json.loads(run(
                [sys.executable, str(cli), "validate", str(fixture), "--complete"], repo,
                scenario_output / "validate.log"))
            if args.trace_processor:
                exported_scenario = scenario_output / "scheduler.perfetto.json"
                run([sys.executable, str(cli), "export", str(fixture), "-o", str(exported_scenario)],
                    repo, scenario_output / "export.log")
                result["perfetto"] = check_perfetto(args.trace_processor, exported_scenario,
                    scenario_output, repo, requests=scenario["requests"], lanes=lanes,
                    execution_tracks=scenario["requests"], cancelled=0)
            matrix_results.append(result)
            print(f"passed: production Scheduler {lanes}-lane load simulation", flush=True)
        report["checks"]["native_load_matrix"] = {"result": "passed", "scenarios": matrix_results,
            "scope": "production Scheduler and recorder; synthetic work, no EngineCore or GPU"}
        if args.syntax:
            sources = ["src/runtime/engine/engine.cpp", "src/runtime/engine/scheduler_trace.cpp",
                       *[f"src/runtime/engine/{family}_core.cpp" for family in
                         ("qwen4_exp", "gemma4", "flint", "deepseek_v41", "inkling2")],
                       *[f"src/serve/{name}.cpp" for name in
                         ("serve_options", "generation_service", "http_transport", "request_log",
                          "openai_chat_http", "openai_responses_http", "anthropic_messages_http",
                          "llamacpp_http", "decisions_http", "systemone")]]
            for source in sources:
                run([*flags, "-fsyntax-only", source], repo,
                    output / (Path(source).stem + "-syntax.log"))
                print(f"passed: syntax {source}", flush=True)
            generated = output / "generated"
            run([args.cmake, f"-DSRC_DIR={repo}", f"-DOUT={generated / 'ninfer_build_id.h'}",
                 "-DTOOLCHAIN=host-syntax-only", "-P", "cmake/GenerateBuildId.cmake"], repo,
                 output / "generate-build-id.log")
            source = "apps/launcher/main.cpp"
            run([*flags, f"-I{generated}", '-DNINFER_COMMAND="ninfer-serve"',
                 "-DNINFER_ROUTER_LAUNCHER", "-fsyntax-only", source], repo,
                output / "launcher-syntax.log")
            sources.append(source)
            print("passed: syntax serving launcher with upstream-generated build metadata", flush=True)
            report["checks"]["production_cpp_syntax"] = {"result": "passed", "sources": sources,
                "scope": "GCC C++20 host syntax with supplied headers; no device compilation or linking"}
        else:
            report["not_run"].append("C++ family/serving syntax (supply --syntax and SDK includes)")
        if not args.serving:
            report["not_run"].append("existing HTTP/serve-options behavioral tests (supply --serving)")
        report["ok"] = True
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        report["ok"] = False
        report["error"] = str(exc)
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    finally:
        report["elapsed_seconds"] = round(time.monotonic() - started, 3)
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"Report: {output / 'report.json'}", flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
