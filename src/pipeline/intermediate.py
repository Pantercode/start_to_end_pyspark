"""Camada intermediate: validação e carga incremental.

Só entra no processamento o symbol/dia que é novo ou cujo último status no
controle é ERRO. O que já está OK é descartado antes da validação, então dado
correto nunca é regravado.

Saídas:
  int_cotacoes_validadas  registros válidos (overwrite só das partições symbol/data_pregao processadas)
  int_quarentena          registros inválidos com a lista de erros
  controle_processamento  status OK/ERRO de cada symbol/dia processado

O estado é calculado sem o run_id atual, então reexecutar o mesmo run_id
produz o mesmo resultado.
"""
import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline import schemas
from pipeline.config import Caminhos
from pipeline.spark import gravar_particoes, ler_tabela
from pipeline.validacao import aplicar_regras, eh_valido

log = logging.getLogger(__name__)

CHAVE = ["symbol", "data_pregao"]


def estado_atual(controle: DataFrame) -> DataFrame:
    """Último status de cada symbol/dia no histórico do controle."""
    janela = Window.partitionBy(*CHAVE).orderBy(F.col("processado_em").desc(), F.col("run_id").desc())
    return (
        controle.filter(F.col("data_pregao").isNotNull())
        .withColumn("_ordem", F.row_number().over(janela))
        .filter("_ordem = 1")
        .select(*CHAVE, "status")
    )


def filtrar_pendentes(stg: DataFrame, estado: DataFrame) -> DataFrame:
    """Remove da staging o que já está OK. Data nula passa e cai na quarentena."""
    ja_ok = estado.filter(F.col("status") == "OK").select(*CHAVE)
    return stg.join(ja_ok, CHAVE, "left_anti")


def executar_intermediate(spark: SparkSession, cam: Caminhos, run_id: str) -> None:
    stg = ler_tabela(spark, cam.stg_cotacoes, schemas.STG_COTACOES).filter(F.col("run_id") == run_id)
    if stg.isEmpty():
        log.warning("intermediate | staging vazia para run_id=%s", run_id)
        return

    controle_anterior = ler_tabela(spark, cam.controle, schemas.CONTROLE).filter(F.col("run_id") != run_id)
    pendentes = filtrar_pendentes(stg, estado_atual(controle_anterior))

    # localCheckpoint materializa o resultado e desacopla da leitura do controle,
    # que é sobrescrito mais abaixo
    validado = (
        aplicar_regras(pendentes)
        .withColumn("processado_em", F.current_timestamp())
        .localCheckpoint()
    )

    total_stg, total_pend = stg.count(), validado.count()
    validos = validado.filter(eh_valido())
    invalidos = validado.filter(~eh_valido())
    n_ok, n_erro = validos.count(), invalidos.count()

    if n_ok:
        gravar_particoes(validos.select(*schemas.INT_COTACOES.fieldNames()), cam.int_cotacoes, CHAVE)

    if n_erro:
        gravar_particoes(invalidos.select(*schemas.INT_QUARENTENA.fieldNames()), cam.int_quarentena, ["run_id"])
        for linha in invalidos.groupBy("symbol", F.array_join("erros", ",").alias("erros")).count().collect():
            log.warning("intermediate | quarentena | %s | %s | %s registros", linha.symbol, linha.erros, linha["count"])

    if total_pend:
        controle = validado.select(
            *CHAVE,
            "data_texto",
            F.when(eh_valido(), "OK").otherwise("ERRO").alias("status"),
            F.array_join("erros", ",").alias("erros"),
            "processado_em",
            "run_id",
        )
        gravar_particoes(controle, cam.controle, ["run_id"])

    log.info(
        "intermediate | run_id=%s | staging=%s | já OK (ignorados)=%s | processados=%s | ok=%s | erro=%s",
        run_id, total_stg, total_stg - total_pend, total_pend, n_ok, n_erro,
    )
