"""Configuração via variáveis de ambiente e caminhos das tabelas."""
import os
import re
from dataclasses import dataclass
from pathlib import Path

RAIZ_PROJETO = Path(__file__).resolve().parents[2]

API_KEY = os.getenv("ALPHAVANTAGE_API_KEY", "")
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "IBM,AAPL,MSFT").split(",") if s.strip()]
DATA_DIR = Path(os.getenv("PIPELINE_DATA_DIR", RAIZ_PROJETO / "data"))


def normalizar_run_id(run_id: str) -> str:
    # run_id do Airflow tem ':' e '+', que não servem para nome de pasta
    return re.sub(r"[^A-Za-z0-9_-]", "_", run_id)


@dataclass(frozen=True)
class Caminhos:
    """Caminho de cada tabela a partir da pasta base de dados."""

    base: Path

    def _p(self, *partes: str) -> str:
        return (self.base.joinpath(*partes)).as_posix()

    def raw_run(self, run_id: str) -> str:
        return self._p("raw", "alpha_vantage", f"run_id={run_id}")

    @property
    def stg_cotacoes(self) -> str:
        return self._p("staging", "stg_cotacoes_diarias")

    @property
    def int_cotacoes(self) -> str:
        return self._p("intermediate", "int_cotacoes_validadas")

    @property
    def int_quarentena(self) -> str:
        return self._p("intermediate", "int_quarentena")

    @property
    def controle(self) -> str:
        return self._p("controle", "controle_processamento")

    @property
    def mart_diario(self) -> str:
        return self._p("marts", "mart_cotacoes_diarias")

    @property
    def mart_mensal(self) -> str:
        return self._p("marts", "mart_resumo_mensal")
