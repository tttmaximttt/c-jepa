from pathlib import Path

import pytest

from cjepa.data.synthetic import synthetic_dataset
from cjepa.runner.sweep import SweepSpec

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def tiny_spec() -> SweepSpec:
    return SweepSpec.from_yaml(FIXTURES / "tiny-sweep.yaml")


@pytest.fixture(scope="session")
def tiny_records(tiny_spec):
    return synthetic_dataset(tiny_spec)
