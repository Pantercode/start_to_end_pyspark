"""Regras de qualidade.

Cada regra é uma condição que indica erro. O registro recebe na coluna 'erros'
o nome de todas as regras que violou; registro válido tem a lista vazia.
Nova regra: adicionar em _regras().
"""
from functools import reduce
from operator import or_

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

PRECOS = ["abertura", "maxima", "minima", "fechamento"]


def _regras() -> dict[str, Column]:
    c = F.col
    mesma_chave = Window.partitionBy("symbol", "data_pregao")
    return {
        "symbol_vazio": c("symbol").isNull() | (c("symbol") == ""),
        "data_invalida": c("data_pregao").isNull(),
        "data_futura": c("data_pregao") > F.current_date(),
        "preco_nulo": reduce(or_, [c(p).isNull() for p in PRECOS]),
        "preco_nao_positivo": reduce(or_, [c(p) <= 0 for p in PRECOS]),
        "maxima_menor_que_minima": c("maxima") < c("minima"),
        "abertura_fora_da_faixa": (c("abertura") > c("maxima")) | (c("abertura") < c("minima")),
        "fechamento_fora_da_faixa": (c("fechamento") > c("maxima")) | (c("fechamento") < c("minima")),
        "volume_invalido": c("volume").isNull() | (c("volume") < 0),
        "registro_duplicado": F.count(F.lit(1)).over(mesma_chave) > 1,
    }


def aplicar_regras(df: DataFrame) -> DataFrame:
    # when() sem otherwise() vira null quando a regra passa; array_compact remove os nulls
    marcacoes = [F.when(cond, F.lit(nome)) for nome, cond in _regras().items()]
    return df.withColumn("erros", F.array_compact(F.array(*marcacoes)))


def eh_valido() -> Column:
    return F.size("erros") == 0
