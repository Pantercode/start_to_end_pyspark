"""Camada marts: indicadores diários e resumo mensal.

Recalcula apenas os symbols com dia OK nesta execução. Retorno e média móvel
dependem dos pregões anteriores, então o cálculo usa todo o histórico do symbol,
mas só grava a partir do menor dia afetado. No mensal, só os meses afetados
são regravados.
"""
import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline import schemas
from pipeline.config import Caminhos
from pipeline.spark import gravar_particoes, ler_tabela

log = logging.getLogger(__name__)


def calcular_diario(base: DataFrame) -> DataFrame:
    """Retorno diário, amplitude e médias móveis de 5 e 20 pregões sobre o fechamento."""
    w = Window.partitionBy("symbol").orderBy("data_pregao")
    return (
        base.withColumn("fechamento_anterior", F.lag("fechamento").over(w))
        .withColumn("retorno_diario_pct",
                    F.round((F.col("fechamento") / F.col("fechamento_anterior") - 1) * 100, 4))
        .withColumn("amplitude_pct",
                    F.round((F.col("maxima") - F.col("minima")) / F.col("minima") * 100, 4))
        .withColumn("media_movel_5", F.round(F.avg("fechamento").over(w.rowsBetween(-4, 0)), 4))
        .withColumn("media_movel_20", F.round(F.avg("fechamento").over(w.rowsBetween(-19, 0)), 4))
    )


def calcular_mensal(base: DataFrame) -> DataFrame:
    """Abertura do primeiro pregão, fechamento do último, máx/mín, volume e variação do mês."""
    return (
        base.withColumn("ano_mes", F.date_format("data_pregao", "yyyy-MM"))
        .groupBy("symbol", "ano_mes")
        .agg(
            F.min_by("abertura", "data_pregao").alias("abertura_mes"),
            F.max_by("fechamento", "data_pregao").alias("fechamento_mes"),
            F.max("maxima").alias("maxima_mes"),
            F.min("minima").alias("minima_mes"),
            F.sum("volume").alias("volume_total"),
            F.count(F.lit(1)).cast("int").alias("dias_pregao"),
        )
        .withColumn("variacao_mes_pct",
                    F.round((F.col("fechamento_mes") / F.col("abertura_mes") - 1) * 100, 4))
    )


def executar_marts(spark: SparkSession, cam: Caminhos, run_id: str) -> None:
    afetados = (
        ler_tabela(spark, cam.controle, schemas.CONTROLE)
        .filter((F.col("run_id") == run_id) & (F.col("status") == "OK"))
        .groupBy("symbol")
        .agg(F.min("data_pregao").alias("data_inicio"))
    )
    if afetados.isEmpty():
        log.info("marts | nada novo para run_id=%s, marts não foram tocados", run_id)
        return

    base = ler_tabela(spark, cam.int_cotacoes, schemas.INT_COTACOES).join(F.broadcast(afetados), "symbol")
    auditoria = [F.lit(run_id).alias("run_id_calculo"), F.current_timestamp().alias("calculado_em")]

    diario = (
        calcular_diario(base)
        .filter(F.col("data_pregao") >= F.col("data_inicio"))
        .select("*", *auditoria)
        .select(*schemas.MART_DIARIO.fieldNames())
        .localCheckpoint()
    )
    gravar_particoes(diario, cam.mart_diario, ["symbol", "data_pregao"])

    meses_afetados = diario.select("symbol", F.date_format("data_pregao", "yyyy-MM").alias("ano_mes")).distinct()
    mensal = (
        calcular_mensal(base)
        .join(meses_afetados, ["symbol", "ano_mes"])
        .select("*", *auditoria)
        .select(*schemas.MART_MENSAL.fieldNames())
    )
    gravar_particoes(mensal, cam.mart_mensal, ["symbol", "ano_mes"])

    for linha in afetados.collect():
        log.info("marts | %s recalculado a partir de %s", linha.symbol, linha.data_inicio)
    log.info("marts | run_id=%s | diário=%s linhas | mensal=%s meses", run_id, diario.count(), meses_afetados.count())
