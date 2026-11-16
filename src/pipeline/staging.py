"""Camada staging: converte o JSON do raw em uma linha por symbol/dia, com tipos.

Só faz conversão de tipo. Valor que não converte vira null (try_cast) e é
barrado depois, na validação do intermediate.
"""
import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import schemas
from pipeline.config import Caminhos
from pipeline.spark import gravar_particoes

log = logging.getLogger(__name__)


def transformar_raw(bruto: DataFrame, run_id: str) -> DataFrame:
    # "Time Series (Daily)" é um map {data: preços}; o explode gera uma linha por data
    serie = F.col("payload").getField("Time Series (Daily)")
    v = F.col("v")
    return (
        bruto.select("symbol", "extraido_em", F.explode(serie).alias("data_texto", "v"))
        .select(
            F.upper(F.trim("symbol")).alias("symbol"),
            F.col("data_texto").try_cast("date").alias("data_pregao"),
            "data_texto",
            v.getField("1. open").try_cast("double").alias("abertura"),
            v.getField("2. high").try_cast("double").alias("maxima"),
            v.getField("3. low").try_cast("double").alias("minima"),
            v.getField("4. close").try_cast("double").alias("fechamento"),
            v.getField("5. volume").try_cast("bigint").alias("volume"),
            F.col("extraido_em").try_cast("timestamp").alias("extraido_em"),
            F.lit(run_id).alias("run_id"),
        )
    )


def executar_staging(spark: SparkSession, cam: Caminhos, run_id: str) -> None:
    pasta = cam.raw_run(run_id)
    if not list(Path(pasta).glob("*.json")):
        raise FileNotFoundError(f"Nenhum JSON no raw para run_id={run_id}: {pasta}")

    bruto = spark.read.schema(schemas.RAW).option("pathGlobFilter", "*.json").json(pasta)
    df = transformar_raw(bruto, run_id)

    gravar_particoes(df, cam.stg_cotacoes, ["run_id"])
    log.info("staging | run_id=%s | %s linhas", run_id, df.count())
