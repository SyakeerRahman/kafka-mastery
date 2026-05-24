"""Smoke tests: imports work and modules expose what we expect.

Run with: pytest -q
No broker required.
"""

import importlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def test_producer_imports():
    mod = importlib.import_module("app.producer")
    assert hasattr(mod, "main")
    assert mod.TOPIC == "orders"


def test_consumer_imports():
    mod = importlib.import_module("app.consumer")
    assert hasattr(mod, "main")
    assert mod.TOPIC == "orders"


def test_admin_imports():
    mod = importlib.import_module("app.admin")
    assert hasattr(mod, "main")
