"""Cenário completo do incremental, sem chamar a API.

Execução 1: 3 dias, o dia 03 vem com erro (máxima < mínima).
Execução 2: a API manda o dia 03 corrigido, um dia novo (06) e o dia 02 com valor
            diferente. Esperado:
  - dia 03 reprocessado e liberado;
  - dia 06 processado;
  - dia 02 (que já estava OK) NÃO é tocado: continua com o valor e o run_id da execução 1.
"""
from datetime import date

from pyspark.sql import functions as F

from conftest import payload
from pipeline import schemas
from pipeline.intermediate import executar_intermediate
from pipeline.marts import executar_marts
from pipeline.raw import salvar_raw
from pipeline.spark import ler_tabela
from pipeline.staging import executar_staging


def _rodar(spark, cam, run_id, dias):
    salvar_raw(cam, run_id, "IBM", payload(dias))
    executar_staging(spark, cam, run_id)
    executar_intermediate(spark, cam, run_id)
    executar_marts(spark, cam, run_id)


def _por_dia(df, *colunas):
    return {r.data_pregao: tuple(r[c] for c in colunas) for r in df.collect()}


def test_reprocessa_so_o_que_deu_erro(spark, cam):
    _rodar(spark, cam, "run1", {
        "2025-01-02": (10, 12, 9, 11, 100),
        "2025-01-03": (11, 10, 12, 11, 100),  # ERRO: máxima < mínima
        "2025-01-01": (9, 10, 8, 10, 100),
    })

    validos = ler_tabela(spark, cam.int_cotacoes, schemas.INT_COTACOES)
    assert set(_por_dia(validos)) == {date(2025, 1, 1), date(2025, 1, 2)}
    quarentena = ler_tabela(spark, cam.int_quarentena, schemas.INT_QUARENTENA)
    assert [r.data_texto for r in quarentena.collect()] == ["2025-01-03"]

    _rodar(spark, cam, "run2", {
        "2025-01-01": (9, 10, 8, 10, 100),
        "2025-01-02": (99, 99, 99, 99, 999),   # já estava OK -> deve ser ignorado
        "2025-01-03": (11, 13, 10, 12, 100),   # corrigido
        "2025-01-06": (12, 14, 11, 13, 100),   # novo
    })

    validos = _por_dia(ler_tabela(spark, cam.int_cotacoes, schemas.INT_COTACOES), "fechamento", "run_id")
    assert validos == {
        date(2025, 1, 1): (10.0, "run1"),
        date(2025, 1, 2): (11.0, "run1"),  # intacto
        date(2025, 1, 3): (12.0, "run2"),  # reprocessado
        date(2025, 1, 6): (13.0, "run2"),  # novo
    }

    # Controle: estado atual tem tudo OK
    controle = ler_tabela(spark, cam.controle, schemas.CONTROLE)
    run2 = controle.filter(F.col("run_id") == "run2")
    assert sorted(r.data_texto for r in run2.collect()) == ["2025-01-03", "2025-01-06"]

    # Mart: recalcula do menor dia afetado (03) em diante; 01 e 02 continuam da run1
    mart = _por_dia(ler_tabela(spark, cam.mart_diario, schemas.MART_DIARIO),
                    "run_id_calculo", "fechamento_anterior")
    assert mart[date(2025, 1, 1)][0] == "run1"
    assert mart[date(2025, 1, 2)][0] == "run1"
    assert mart[date(2025, 1, 3)] == ("run2", 11.0)
    assert mart[date(2025, 1, 6)] == ("run2", 12.0)

    mensal = ler_tabela(spark, cam.mart_mensal, schemas.MART_MENSAL).collect()
    assert len(mensal) == 1
    assert (mensal[0].abertura_mes, mensal[0].fechamento_mes, mensal[0].dias_pregao) == (9.0, 13.0, 4)


def test_rodar_mesma_execucao_duas_vezes_nao_muda_nada(spark, cam):
    dias = {"2025-01-02": (10, 12, 9, 11, 100), "2025-01-03": (11, 10, 12, 11, 100)}
    _rodar(spark, cam, "run1", dias)
    _rodar(spark, cam, "run1", dias)

    assert ler_tabela(spark, cam.int_cotacoes, schemas.INT_COTACOES).count() == 1
    assert ler_tabela(spark, cam.int_quarentena, schemas.INT_QUARENTENA).count() == 1
    assert ler_tabela(spark, cam.controle, schemas.CONTROLE).count() == 2


def test_execucao_sem_novidade_nao_toca_nada(spark, cam):
    dias = {"2025-01-02": (10, 12, 9, 11, 100)}
    _rodar(spark, cam, "run1", dias)
    _rodar(spark, cam, "run2", dias)

    assert ler_tabela(spark, cam.controle, schemas.CONTROLE).filter("run_id = 'run2'").count() == 0
    mart = ler_tabela(spark, cam.mart_diario, schemas.MART_DIARIO).collect()
    assert [r.run_id_calculo for r in mart] == ["run1"]
