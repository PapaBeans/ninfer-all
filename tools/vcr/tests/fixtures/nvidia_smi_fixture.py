#!/usr/bin/env python3
"""Explicit subprocess adapter fixture. Does not install or replace nvidia-smi."""

import sys

EXPECTED = "--query-gpu=uuid,index,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw,power.limit,clocks.current.sm"
if sys.argv[1:] != [EXPECTED, "--format=csv,noheader,nounits"]:
    sys.stderr.write("Unexpected query contract\n")
    raise SystemExit(2)

sys.stdout.write('GPU-test-4090, 0, "NVIDIA GeForce RTX 4090, test fixture", 0, 32768, 49152, 42, 111.75, 450, 2520\n')
sys.stdout.write('GPU-test-5070, 1, NVIDIA GeForce RTX 5070 Ti, 7, 1536, 16384, 36, 27.50, 300, 900\n')
