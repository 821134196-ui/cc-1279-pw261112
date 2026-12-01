#!/usr/bin/env python3
"""Root entry point for the fixed-scenario half-duplex quota simulation.

Usage:
    python3 run_scenario.py                 # run the built-in fixed event script
    python3 run_scenario.py --out artifacts
    python3 run_scenario.py --script my_script.json
    python3 -m unittest discover -s tests  # run the test suite
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from halflink.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
