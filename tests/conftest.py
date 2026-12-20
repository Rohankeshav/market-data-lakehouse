from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def btc_sample() -> Path:
    return FIXTURES / "BTCUSDT-trades-sample.csv"


@pytest.fixture
def eth_sample() -> Path:
    return FIXTURES / "ETHUSDT-trades-sample.csv"
