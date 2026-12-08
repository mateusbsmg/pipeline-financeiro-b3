"""
API fake de cotacoes B3 - Trabalho Final de Orquestracao de Workflow.

Serve historico real (exportado do MetaTrader 5) um candle por vez, por
ticker, avancando um cursor interno a cada chamada - isso simula "o tempo
passando" sem depender do relogio real, permitindo demonstrar e testar o
pipeline repetidamente sobre meses de historico em poucos minutos.

Tambem injeta falhas de proposito (configuravel por variavel de ambiente),
para que o retry/resiliencia do orquestrador seja exercitado de verdade, nao
so configurado.

Variaveis de ambiente:
    FAULT_RATE   - probabilidade (0 a 1) de uma chamada a /quote/{ticker}
                   sofrer uma falha injetada. Default: 0 (desligado).
    FAULT_TYPES  - tipos de falha elegiveis quando uma falha e sorteada,
                   separados por virgula. Default: "500,timeout,429,malformed".
    TIMEOUT_SECONDS - quanto tempo o endpoint "dorme" no tipo de falha
                   "timeout", antes de responder. Default: 15.
"""

import os
import random
import time
from pathlib import Path
from typing import Optional

import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

DATA_DIR = Path(__file__).resolve().parent / "data"

TIMEOUT_SECONDS = float(os.environ.get("TIMEOUT_SECONDS", "15"))

# config de falha mutavel em runtime (ver /admin/fault) - comeca com o valor
# das variaveis de ambiente, mas pode ser trocada sem reiniciar o container,
# o que facilita rodar os casos de teste de QA um atras do outro.
_fault_config = {
    "rate": float(os.environ.get("FAULT_RATE", "0")),
    "types": os.environ.get("FAULT_TYPES", "500,timeout,429,malformed").split(","),
}


class FaultConfig(BaseModel):
    rate: float
    types: list[str] = ["500", "timeout", "429", "malformed"]

app = FastAPI(title="API fake de cotacoes B3")

# ticker -> DataFrame com o historico completo (carregado uma vez na subida)
_historico: dict[str, pd.DataFrame] = {}
# ticker -> indice do proximo candle a ser servido
_cursores: dict[str, int] = {}


@app.on_event("startup")
def carregar_historico():
    if not DATA_DIR.exists():
        raise RuntimeError(f"Pasta de dados nao encontrada: {DATA_DIR}")

    for caminho in sorted(DATA_DIR.glob("*.csv")):
        ticker = caminho.stem
        df = pd.read_csv(caminho)
        _historico[ticker] = df
        _cursores[ticker] = 0
        print(f"[fake-b3-api] {ticker}: {len(df)} candles carregados")


def _sortear_falha() -> Optional[str]:
    if _fault_config["rate"] <= 0 or random.random() > _fault_config["rate"]:
        return None
    return random.choice(_fault_config["types"])


@app.get("/health")
def health():
    return {"status": "ok", "tickers": list(_historico.keys())}


@app.get("/admin/fault")
def obter_config_falha():
    return _fault_config


@app.post("/admin/fault")
def configurar_falha(config: FaultConfig):
    _fault_config["rate"] = config.rate
    _fault_config["types"] = config.types
    return _fault_config


@app.get("/quote/{ticker}")
def obter_cotacao(ticker: str):
    ticker = ticker.upper()
    if ticker not in _historico:
        raise HTTPException(status_code=404, detail=f"ticker desconhecido: {ticker}")

    falha = _sortear_falha()

    if falha == "500":
        raise HTTPException(status_code=500, detail="erro interno simulado")

    if falha == "timeout":
        time.sleep(TIMEOUT_SECONDS)
        # se o cliente ainda estiver esperando depois do "timeout", respondemos
        # normalmente - quem deve abortar antes disso e o timeout do cliente HTTP.

    if falha == "429":
        return JSONResponse(
            status_code=429,
            content={"detail": "limite de requisicoes simulado"},
            headers={"Retry-After": "2"},
        )

    df = _historico[ticker]
    indice = _cursores[ticker] % len(df)
    linha = df.iloc[indice].to_dict()
    _cursores[ticker] = (indice + 1) % len(df)

    candle = {
        "ticker": ticker,
        "timestamp": linha["timestamp"],
        "open": linha["open"],
        "high": linha["high"],
        "low": linha["low"],
        "close": linha["close"],
        "volume": linha["volume"],
    }

    if falha == "malformed":
        # remove um campo obrigatorio e troca o tipo de outro, para exercitar
        # a validacao de dados do pipeline (mesmo padrao do Exercicio 4)
        candle["close"] = None
        candle["volume"] = "nao-e-um-numero"

    return candle


@app.post("/quote/{ticker}/reset")
def resetar_cursor(ticker: str):
    ticker = ticker.upper()
    if ticker not in _historico:
        raise HTTPException(status_code=404, detail=f"ticker desconhecido: {ticker}")
    _cursores[ticker] = 0
    return {"ticker": ticker, "cursor": 0}
