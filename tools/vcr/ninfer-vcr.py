#!/usr/bin/env python3
"""Run in place: python3.11 tools/vcr/ninfer-vcr.py --help."""
import sys

if sys.version_info < (3, 11):
    raise SystemExit("NInfer VCR requires Python 3.11 or newer; on Windows use py -3.11.")

from ninfer_vcr.__main__ import main

if __name__ == "__main__":
    raise SystemExit(main())
