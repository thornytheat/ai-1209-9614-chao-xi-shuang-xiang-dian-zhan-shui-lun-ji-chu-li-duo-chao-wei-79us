"""Pytest bootstrap: make the zero-dependency ``src`` layout importable.

The canonical test invocation is ``PYTHONPATH=src python3 -m unittest ...`` (see README and
Makefile); this conftest additionally lets plain ``pytest`` from the repository root import
the package without an installed wheel.
"""

import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parent / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))
