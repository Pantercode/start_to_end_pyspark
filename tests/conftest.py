import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline.config import Caminhos  # noqa: E402
from pipeline.spark import criar_spark  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = criar_spark("testes")
    yield s
    s.stop()


@pytest.fixture
def cam(tmp_path):
    return Caminhos(tmp_path / "data")


def payload(dias: dict) -> dict:
    """Monta um JSON igual ao da API. dias = {"2025-01-02": (abertura, maxima, minima, fechamento, volume)}"""
    return {
        "Meta Data": {"2. Symbol": "TESTE"},
        "Time Series (Daily)": {
            d: {"1. open": str(o), "2. high": str(h), "3. low": str(l), "4. close": str(c), "5. volume": str(v)}
            for d, (o, h, l, c, v) in dias.items()
        },
    }
