"""Carbon Quotes is an extra: importing carbium.quotes never loads gRPC, and making a client without the extra raises one
clear error naming it. Runs with and without the extra installed."""
from __future__ import annotations

import subprocess
import sys

import pytest

CHILD = """
import sys
sys.modules['grpc'] = None  # as if the extra were not installed
import carbium, carbium.quotes
try:
    carbium.quotes.{make}()
except carbium.CarbiumError as e:
    print(e.kind, e.message)
"""


def test_importing_the_module_never_loads_grpc():
    child = subprocess.run([sys.executable, "-c", "import sys, carbium.quotes; print(sorted(m for m in sys.modules if m.split('.')[0] in ('grpc', 'google')))"],
                           capture_output=True, text=True)
    assert (child.returncode, child.stdout.strip()) == (0, "[]"), child.stderr


@pytest.mark.parametrize("make", ["carbon_quotes", "async_carbon_quotes"])
def test_a_client_without_the_extra_raises_one_error_that_names_it(make):
    child = subprocess.run([sys.executable, "-c", CHILD.format(make=make)], capture_output=True, text=True)
    assert child.returncode == 0, child.stderr
    assert child.stdout.startswith("request Carbon Quotes needs the quotes extra: pip install 'carbium[quotes]' ("), child.stdout
