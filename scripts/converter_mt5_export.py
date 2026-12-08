"""
Converte os exports nativos do MetaTrader 5 (fake_api/data/raw_mt5/*.csv) para
o formato normalizado que a API fake consome (fake_api/data/*.csv).

Formato de entrada (export nativo do MT5, separado por tab):
    <DATE>  <TIME>  <OPEN>  <HIGH>  <LOW>  <CLOSE>  <TICKVOL>  <VOL>  <SPREAD>
    2026.09.01  10:00:00  45.50  45.90  45.50  45.85  1031  853100  1

Formato de saida (usado pela fake_api e pelo pipeline):
    timestamp,open,high,low,close,volume
    2026-09-01T10:00:00,45.50,45.90,45.50,45.85,1031

Usa TICKVOL (numero de negocios no candle) como volume - e um indicador mais
padronizado entre ativos do que o campo <VOL> do MT5, que mistura volume
financeiro com volume de contrato dependendo do simbolo/corretora.

Uso:
    python converter_mt5_export.py
"""

from pathlib import Path

import pandas as pd

RAW_DIR = Path(__file__).resolve().parent.parent / "fake_api" / "data" / "raw_mt5"
SAIDA_DIR = RAW_DIR.parent


def converter_arquivo(caminho_raw: Path) -> pd.DataFrame:
    df = pd.read_csv(caminho_raw, sep="\t")
    df.columns = [c.strip("<>").lower() for c in df.columns]

    timestamp = pd.to_datetime(
        df["date"].str.replace(".", "-", regex=False) + " " + df["time"]
    )

    saida = pd.DataFrame(
        {
            "timestamp": timestamp.dt.strftime("%Y-%m-%dT%H:%M:%S"),
            "open": df["open"],
            "high": df["high"],
            "low": df["low"],
            "close": df["close"],
            "volume": df["tickvol"],
        }
    )
    return saida.sort_values("timestamp").reset_index(drop=True)


def main():
    arquivos_raw = sorted(RAW_DIR.glob("*.csv"))
    if not arquivos_raw:
        raise RuntimeError(f"Nenhum CSV encontrado em {RAW_DIR}")

    for caminho_raw in arquivos_raw:
        ticker = caminho_raw.stem
        df = converter_arquivo(caminho_raw)
        caminho_saida = SAIDA_DIR / f"{ticker}.csv"
        df.to_csv(caminho_saida, index=False)
        print(f"{ticker}: {len(df)} candles -> {caminho_saida}")


if __name__ == "__main__":
    main()
