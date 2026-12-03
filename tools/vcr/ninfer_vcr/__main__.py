from __future__ import annotations

import argparse
import json
import sys
import tempfile
import threading
import webbrowser
from pathlib import Path
from contextlib import ExitStack

from . import __version__
from .demo import DemoProducer
from .server import CaptureStore, make_server
from .telemetry import TelemetryCollector
from .trace import TraceError, perfetto, read_events, validate


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NInfer native scheduler recorder companion")
    parser.add_argument("--version", action="version", version=f"NInfer VCR {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve", help="watch an instrumented server's JSONL file locally")
    serve.add_argument("--trace", required=True, type=Path)
    inspect = sub.add_parser("inspect", help="inspect a saved JSONL or gzip recording with a frozen clock")
    inspect.add_argument("trace", type=Path)
    demo = sub.add_parser("demo", help="run an explicitly simulated live Scheduler timeline; no GPU required")
    demo.add_argument("--scenario", choices=("contention", "recovery"), default="contention")
    demo.add_argument("--duration", type=float, default=20.0, help="seconds per replay cycle (default: 20)")
    demo.add_argument("--once", action="store_true", help="finish one cycle and leave the viewer open")
    demo.add_argument("--save", type=Path, help="save demo JSONL to a new file; otherwise use a temporary file")
    for command in (serve, inspect, demo):
        command.add_argument("--host", default="127.0.0.1")
        command.add_argument("--port", type=int, default=8765)
        command.add_argument("--max-events", type=int, default=50_000)
        command.add_argument("--max-mib", type=int, default=64)
        command.add_argument("--open", action="store_true", help="open the local viewer in your browser")
        command.add_argument("--gpu-telemetry", choices=("off", "auto", "simulated"),
                             default="simulated" if command is demo else "off",
                             help="off, current-host nvidia-smi, or clearly labeled simulation")
        command.add_argument("--nvidia-smi", default="nvidia-smi", help="explicit nvidia-smi executable path")
    export = sub.add_parser("export", help="convert native JSONL or JSONL.gz to Perfetto JSON")
    export.add_argument("trace", type=Path)
    export.add_argument("-o", "--output", required=True, type=Path)
    check = sub.add_parser("validate", help="check native trace lifecycle and batch invariants")
    check.add_argument("trace", type=Path)
    check.add_argument("--complete", action="store_true", help="require terminal, lossless capture")
    opts = parser.parse_args(argv)
    try:
        if opts.command == "export":
            result = perfetto(read_events(opts.trace))
            with opts.output.open("w", encoding="utf-8") as stream:
                json.dump(result, stream, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                stream.write("\n")
            print(f"Wrote {len(result['traceEvents'])} Perfetto events to {opts.output}")
            return 0
        if opts.command == "validate":
            result = validate(read_events(opts.trace), require_complete=opts.complete)
            print(json.dumps(result, indent=2))
            return 0 if result["ok"] else 1
        with ExitStack() as cleanup:
            mode = {"serve": "live", "inspect": "offline", "demo": "simulation"}[opts.command]
            producer = None
            if opts.command == "demo":
                path = opts.save
                if path is None:
                    temporary = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="ninfer-vcr-demo-"))
                    path = Path(temporary) / "scheduler.jsonl"
                producer = DemoProducer(path.resolve(), scenario=opts.scenario,
                                        duration=opts.duration, once=opts.once)
            else:
                path = opts.trace
            store = CaptureStore(path.resolve(), max_events=opts.max_events,
                                 max_bytes=opts.max_mib << 20, source_mode=mode)
            cleanup.callback(store.close)
            if mode == "offline":
                store.load_offline()
            telemetry = TelemetryCollector(mode=opts.gpu_telemetry, command=opts.nvidia_smi)
            cleanup.callback(telemetry.close)
            server = make_server(store, opts.host, opts.port, telemetry=telemetry)
            cleanup.callback(server.server_close)
            if mode != "offline":
                store.start()
            if producer:
                producer.start()
                cleanup.callback(producer.close)
            telemetry.start()
            address, port = server.server_address
            url = f"http://{address}:{port}"
            print(f"NInfer VCR: {url}\nSource: {store.source}", flush=True)
            if producer:
                print("SIMULATION: replayed native Scheduler fixture; no CUDA inference. Ctrl+C exits.", flush=True)
            elif mode == "offline":
                print("Saved recording: time is frozen; incomplete intervals stay incomplete.", flush=True)
            if opts.open:
                threading.Thread(target=webbrowser.open, args=(url,), daemon=True).start()
            try:
                server.serve_forever(poll_interval=0.2)
            except KeyboardInterrupt:
                pass
        return 0
    except (OSError, TraceError, ValueError) as exc:
        print(f"ninfer-vcr: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
