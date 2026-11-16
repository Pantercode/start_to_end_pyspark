"""Camada raw: busca a série diária na Alpha Vantage e salva o JSON sem alteração.

Cada execução grava em data/raw/alpha_vantage/run_id=<run_id>/<SYMBOL>.json.
O que já foi salvo nunca é sobrescrito por outra execução.
"""
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from pipeline.config import Caminhos

log = logging.getLogger(__name__)

URL = "https://www.alphavantage.co/query"
CHAVE_SERIE = "Time Series (Daily)"


class ErroAPI(Exception):
    pass


def buscar_serie_diaria(symbol: str, api_key: str, outputsize: str = "compact",
                        tentativas: int = 3, espera_s: int = 15) -> dict:
    """Retorna o JSON da API. 'compact' traz os últimos 100 pregões (plano gratuito).

    A API devolve HTTP 200 mesmo com erro, por isso o corpo é verificado:
    'Error Message' é símbolo inválido (falha direto); 'Note'/'Information'
    é limite de uso (espera e tenta de novo).
    """
    params = {"function": "TIME_SERIES_DAILY", "symbol": symbol,
              "outputsize": outputsize, "apikey": api_key}
    ultimo_erro = ""
    for tentativa in range(1, tentativas + 1):
        resp = requests.get(URL, params=params, timeout=30)
        resp.raise_for_status()
        dados = resp.json()

        if CHAVE_SERIE in dados:
            return dados
        if "Error Message" in dados:
            raise ErroAPI(f"{symbol}: {dados['Error Message']}")

        ultimo_erro = dados.get("Note") or dados.get("Information") or str(dados)[:300]
        log.warning("%s: tentativa %s/%s falhou: %s", symbol, tentativa, tentativas, ultimo_erro)
        time.sleep(espera_s * tentativa)

    raise ErroAPI(f"{symbol}: {ultimo_erro}")


def salvar_raw(cam: Caminhos, run_id: str, symbol: str, payload: dict) -> str:
    pasta = Path(cam.raw_run(run_id))
    pasta.mkdir(parents=True, exist_ok=True)
    arquivo = pasta / f"{symbol}.json"
    registro = {
        "symbol": symbol,
        "run_id": run_id,
        "extraido_em": datetime.now(timezone.utc).isoformat(),
        "payload": payload,
    }
    # uma linha só, para o Spark ler sem multiLine
    arquivo.write_text(json.dumps(registro), encoding="utf-8")
    return arquivo.as_posix()


def executar_raw(cam: Caminhos, run_id: str, symbols: list[str], api_key: str) -> None:
    """Falha de um símbolo não interrompe os outros. Só falha a etapa se nenhum der certo."""
    if not api_key:
        raise ValueError("ALPHAVANTAGE_API_KEY não configurada (veja o .env.example).")

    falhas = []
    for i, symbol in enumerate(symbols):
        if i:
            time.sleep(2)  # limite de requisições do plano gratuito
        try:
            dados = buscar_serie_diaria(symbol, api_key)
            arquivo = salvar_raw(cam, run_id, symbol, dados)
            log.info("raw | %s | %s dias | %s", symbol, len(dados[CHAVE_SERIE]), arquivo)
        except (ErroAPI, requests.RequestException) as e:
            log.error("raw | falha em %s: %s", symbol, e)
            falhas.append(symbol)

    if len(falhas) == len(symbols):
        raise RuntimeError(f"Nenhum símbolo extraído. Falhas: {falhas}")
