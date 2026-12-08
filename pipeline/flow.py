"""
Pipeline financeiro B3 - Trabalho Final de Orquestracao de Workflow.

Flow Prefect: busca cotacoes -> calcula indicadores tecnicos -> persiste
historico (idempotente) -> avalia alertas -> grava manifesto da execucao.

Roda com `flow.serve(interval=...)`: o proprio processo fica no ar,
registrado no prefect-server, disparando a cada N segundos.
"""

import json
import os
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pandas as pd
from prefect import flow, task

API_BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000")
TICKERS = os.environ.get("TICKERS", "PETR4,VALE3,ITUB4").split(",")
INTERVALO_SEGUNDOS = int(os.environ.get("INTERVALO_SEGUNDOS", "60"))

DB_PATH = Path(os.environ.get("DB_PATH", "/data/pipeline.db"))
SAIDA_DIR = Path(os.environ.get("SAIDA_DIR", "/data"))

HTTP_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT_SECONDS", "5"))

CAMPOS_OBRIGATORIOS = ["ticker", "timestamp", "open", "high", "low", "close", "volume"]


def _conectar_db() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS candles (
            ticker TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            open REAL, high REAL, low REAL, close REAL, volume REAL,
            PRIMARY KEY (ticker, timestamp)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS alerts (
            id TEXT PRIMARY KEY,
            ticker TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            tipo TEXT NOT NULL,
            detalhe TEXT NOT NULL,
            criado_em TEXT NOT NULL
        )
        """
    )
    conn.commit()
    return conn


@task(name="buscar_cotacoes", retries=3, retry_delay_seconds=2, log_prints=True)
def buscar_cotacoes(tickers: list[str]) -> list[dict]:
    cotacoes = []
    with httpx.Client(timeout=HTTP_TIMEOUT) as client:
        for ticker in tickers:
            resposta = client.get(f"{API_BASE_URL}/quote/{ticker}")
            resposta.raise_for_status()
            cotacoes.append(resposta.json())
    print(f"buscar_cotacoes: {len(cotacoes)} cotacao(oes) obtida(s) de {len(tickers)} ticker(s)")
    return cotacoes


@task(name="validar_cotacoes", log_prints=True)
def validar_cotacoes(cotacoes: list[dict]) -> pd.DataFrame:
    validas = []
    rejeitadas = []

    for c in cotacoes:
        problema = None
        for campo in CAMPOS_OBRIGATORIOS:
            if c.get(campo) is None:
                problema = f"campo '{campo}' ausente/nulo"
                break
        if problema is None:
            for campo in ["open", "high", "low", "close", "volume"]:
                try:
                    float(c[campo])
                except (TypeError, ValueError):
                    problema = f"campo '{campo}' nao numerico: {c[campo]!r}"
                    break

        if problema:
            rejeitadas.append({**c, "motivo_rejeicao": problema})
        else:
            validas.append(c)

    if rejeitadas:
        print(f"validar_cotacoes: {len(rejeitadas)} cotacao(oes) rejeitada(s): "
              + "; ".join(f"{r.get('ticker')}: {r['motivo_rejeicao']}" for r in rejeitadas))
    else:
        print("validar_cotacoes: nenhum problema encontrado")

    return pd.DataFrame(validas, columns=["ticker", "timestamp", "open", "high", "low", "close", "volume"])


@task(name="calcular_indicadores", log_prints=True)
def calcular_indicadores(df_novas: pd.DataFrame) -> pd.DataFrame:
    if df_novas.empty:
        return df_novas

    conn = _conectar_db()
    resultados = []

    for ticker in df_novas["ticker"].unique():
        historico = pd.read_sql(
            "SELECT * FROM candles WHERE ticker = ? ORDER BY timestamp",
            conn, params=(ticker,),
        )
        novas_ticker = df_novas[df_novas["ticker"] == ticker]
        completo = pd.concat([historico, novas_ticker], ignore_index=True)
        completo = completo.drop_duplicates(subset=["timestamp"], keep="last").sort_values("timestamp")

        completo["sma9"] = completo["close"].rolling(9).mean()
        completo["sma21"] = completo["close"].rolling(21).mean()

        delta = completo["close"].diff()
        ganho = delta.clip(lower=0).rolling(14).mean()
        perda = (-delta.clip(upper=0)).rolling(14).mean()
        rs = ganho / perda.replace(0, pd.NA)
        completo["rsi14"] = 100 - (100 / (1 + rs))

        media20 = completo["close"].rolling(20).mean()
        desvio20 = completo["close"].rolling(20).std()
        completo["bb_sup"] = media20 + 2 * desvio20
        completo["bb_inf"] = media20 - 2 * desvio20

        novas_com_indicadores = completo[completo["timestamp"].isin(novas_ticker["timestamp"])]
        resultados.append(novas_com_indicadores)

    conn.close()
    resultado = pd.concat(resultados, ignore_index=True)
    print(f"calcular_indicadores: indicadores calculados para {len(resultado)} candle(s) novo(s)")
    return resultado


@task(name="persistir_historico", log_prints=True)
def persistir_historico(df: pd.DataFrame) -> int:
    if df.empty:
        print("persistir_historico: nada a gravar")
        return 0

    conn = _conectar_db()
    antes = conn.execute("SELECT COUNT(*) FROM candles").fetchone()[0]

    colunas_candles = ["ticker", "timestamp", "open", "high", "low", "close", "volume"]
    df[colunas_candles].to_sql("candles_stage", conn, if_exists="replace", index=False)
    conn.execute(
        """
        INSERT INTO candles (ticker, timestamp, open, high, low, close, volume)
        SELECT ticker, timestamp, open, high, low, close, volume FROM candles_stage
        WHERE true
        ON CONFLICT(ticker, timestamp) DO UPDATE SET
            open=excluded.open, high=excluded.high, low=excluded.low,
            close=excluded.close, volume=excluded.volume
        """
    )
    conn.execute("DROP TABLE candles_stage")
    conn.commit()

    depois = conn.execute("SELECT COUNT(*) FROM candles").fetchone()[0]
    conn.close()
    print(f"persistir_historico: {depois - antes} linha(s) nova(s) (upsert idempotente, "
          f"chave ticker+timestamp)")
    return depois - antes


@task(name="avaliar_alertas", log_prints=True)
def avaliar_alertas(df: pd.DataFrame) -> list[dict]:
    alertas = []

    for _, linha in df.iterrows():
        if pd.isna(linha.get("rsi14")):
            continue

        if linha["rsi14"] > 70:
            alertas.append({"ticker": linha["ticker"], "timestamp": linha["timestamp"],
                             "tipo": "rsi_sobrecompra", "detalhe": f"RSI14={linha['rsi14']:.1f}"})
        elif linha["rsi14"] < 30:
            alertas.append({"ticker": linha["ticker"], "timestamp": linha["timestamp"],
                             "tipo": "rsi_sobrevenda", "detalhe": f"RSI14={linha['rsi14']:.1f}"})

        if not pd.isna(linha.get("bb_sup")) and linha["close"] >= linha["bb_sup"]:
            alertas.append({"ticker": linha["ticker"], "timestamp": linha["timestamp"],
                             "tipo": "bollinger_superior",
                             "detalhe": f"close={linha['close']:.2f} >= banda_sup={linha['bb_sup']:.2f}"})
        elif not pd.isna(linha.get("bb_inf")) and linha["close"] <= linha["bb_inf"]:
            alertas.append({"ticker": linha["ticker"], "timestamp": linha["timestamp"],
                             "tipo": "bollinger_inferior",
                             "detalhe": f"close={linha['close']:.2f} <= banda_inf={linha['bb_inf']:.2f}"})

        if not pd.isna(linha.get("sma9")) and not pd.isna(linha.get("sma21")):
            if linha["sma9"] > linha["sma21"]:
                alertas.append({"ticker": linha["ticker"], "timestamp": linha["timestamp"],
                                 "tipo": "golden_cross", "detalhe": "SMA9 cruzou acima da SMA21"})

    if alertas:
        conn = _conectar_db()
        agora = datetime.now(timezone.utc).isoformat()
        for a in alertas:
            conn.execute(
                "INSERT INTO alerts (id, ticker, timestamp, tipo, detalhe, criado_em) VALUES (?,?,?,?,?,?)",
                (str(uuid.uuid4()), a["ticker"], a["timestamp"], a["tipo"], a["detalhe"], agora),
            )
        conn.commit()
        conn.close()
        print(f"avaliar_alertas: {len(alertas)} alerta(s) disparado(s) -> "
              + "; ".join(f"{a['ticker']}:{a['tipo']}" for a in alertas))
    else:
        print("avaliar_alertas: nenhuma condicao de alerta atingida")

    return alertas


@task(name="gerar_manifest")
def gerar_manifest(run_id, inicio, recebidas, validas, novas_persistidas, alertas, caminho):
    manifesto = {
        "run_id": run_id,
        "executado_em": inicio.isoformat(),
        "duracao_segundos": round(time.time() - inicio.timestamp(), 3),
        "status": "sucesso",
        "cotacoes_recebidas": recebidas,
        "cotacoes_validas": validas,
        "cotacoes_rejeitadas": recebidas - validas,
        "candles_novos_persistidos": novas_persistidas,
        "alertas_disparados": len(alertas),
    }
    with open(caminho, "w", encoding="utf-8") as f:
        json.dump(manifesto, f, ensure_ascii=False, indent=2)
    return manifesto


@flow(name="pipeline-financeiro-b3")
def pipeline(tickers: list[str] | None = None):
    tickers = tickers or TICKERS
    SAIDA_DIR.mkdir(parents=True, exist_ok=True)
    run_id = str(uuid.uuid4())
    inicio = datetime.now(timezone.utc)

    cotacoes = buscar_cotacoes(tickers)
    df_validas = validar_cotacoes(cotacoes)
    df_com_indicadores = calcular_indicadores(df_validas)
    novas_persistidas = persistir_historico(df_com_indicadores)
    alertas = avaliar_alertas(df_com_indicadores)

    manifesto = gerar_manifest(
        run_id, inicio, len(cotacoes), len(df_validas), novas_persistidas, alertas,
        SAIDA_DIR / "run_manifest.json",
    )
    print(json.dumps(manifesto, ensure_ascii=False, indent=2))
    return manifesto


if __name__ == "__main__":
    pipeline.serve(name="pipeline-financeiro-b3", interval=INTERVALO_SEGUNDOS)
