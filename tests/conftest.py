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


def require_xgboost():
    """Skip when xgboost cannot load, not only when it is missing: on macOS it imports
    but fails without the OpenMP runtime (``brew install libomp``)."""
    try:
        import xgboost  # noqa: F401
    except Exception as e:  # noqa: BLE001 -- XGBoostError is not an ImportError
        pytest.skip(f"xgboost unavailable: {type(e).__name__}: {str(e).splitlines()[0][:120]}")


def posix_cmds(cmds):
    """Commands with Windows path separators normalized, so path assertions are portable."""
    return [c.replace("\\\\", "/").replace("\\", "/") for c in cmds]
