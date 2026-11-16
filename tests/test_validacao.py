from datetime import date

from pipeline import schemas
from pipeline.validacao import aplicar_regras


def _linha(symbol="IBM", dia=date(2025, 1, 2), o=10.0, h=12.0, l=9.0, c=11.0, v=100):
    return (symbol, dia, str(dia), o, h, l, c, v, None, "r1")


def _erros(spark, linhas):
    df = spark.createDataFrame(linhas, schemas.STG_COTACOES)
    return {(r.symbol, r.data_texto): sorted(r.erros) for r in aplicar_regras(df).collect()}


def test_registro_valido_nao_tem_erro(spark):
    assert _erros(spark, [_linha()]) == {("IBM", "2025-01-02"): []}


def test_cada_regra(spark):
    linhas = [
        _linha(symbol="A", h=8.0),                 # máxima < mínima (e abertura/fechamento fora)
        _linha(symbol="B", o=None),                # preço nulo
        _linha(symbol="C", o=-1.0),                # preço negativo / abertura fora da faixa
        _linha(symbol="D", v=-5),                  # volume negativo
        _linha(symbol="E", dia=date(2999, 1, 1)),  # data futura
        _linha(symbol="F"), _linha(symbol="F"),    # duplicado
    ]
    erros = _erros(spark, linhas)
    assert "maxima_menor_que_minima" in erros[("A", "2025-01-02")]
    assert erros[("B", "2025-01-02")] == ["preco_nulo"]
    assert "preco_nao_positivo" in erros[("C", "2025-01-02")]
    assert erros[("D", "2025-01-02")] == ["volume_invalido"]
    assert erros[("E", "2999-01-01")] == ["data_futura"]
    assert erros[("F", "2025-01-02")] == ["registro_duplicado"]
