"""Schemas das tabelas. Colunas de partição ficam por último, na ordem em que o Spark lê."""
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------- raw ----------
_VALORES_DIA = StructType([
    StructField("1. open", StringType()),
    StructField("2. high", StringType()),
    StructField("3. low", StringType()),
    StructField("4. close", StringType()),
    StructField("5. volume", StringType()),
])

RAW = StructType([
    StructField("symbol", StringType()),
    StructField("run_id", StringType()),
    StructField("extraido_em", StringType()),
    StructField("payload", StructType([
        StructField("Time Series (Daily)", MapType(StringType(), _VALORES_DIA)),
    ])),
])

_PRECOS = [
    StructField("abertura", DoubleType()),
    StructField("maxima", DoubleType()),
    StructField("minima", DoubleType()),
    StructField("fechamento", DoubleType()),
    StructField("volume", LongType()),
]

# ---------- staging ----------
STG_COTACOES = StructType([
    StructField("symbol", StringType()),
    StructField("data_pregao", DateType()),
    StructField("data_texto", StringType()),
    *_PRECOS,
    StructField("extraido_em", TimestampType()),
    StructField("run_id", StringType()),
])

# ---------- intermediate ----------
INT_COTACOES = StructType([
    *_PRECOS,
    StructField("extraido_em", TimestampType()),
    StructField("processado_em", TimestampType()),
    StructField("run_id", StringType()),
    StructField("symbol", StringType()),
    StructField("data_pregao", DateType()),
])

INT_QUARENTENA = StructType([
    StructField("symbol", StringType()),
    StructField("data_pregao", DateType()),
    StructField("data_texto", StringType()),
    *_PRECOS,
    StructField("erros", ArrayType(StringType())),
    StructField("processado_em", TimestampType()),
    StructField("run_id", StringType()),
])

CONTROLE = StructType([
    StructField("symbol", StringType()),
    StructField("data_pregao", DateType()),
    StructField("data_texto", StringType()),
    StructField("status", StringType()),  # OK | ERRO
    StructField("erros", StringType()),
    StructField("processado_em", TimestampType()),
    StructField("run_id", StringType()),
])

# ---------- marts ----------
MART_DIARIO = StructType([
    *_PRECOS,
    StructField("fechamento_anterior", DoubleType()),
    StructField("retorno_diario_pct", DoubleType()),
    StructField("amplitude_pct", DoubleType()),
    StructField("media_movel_5", DoubleType()),
    StructField("media_movel_20", DoubleType()),
    StructField("run_id_calculo", StringType()),
    StructField("calculado_em", TimestampType()),
    StructField("symbol", StringType()),
    StructField("data_pregao", DateType()),
])

MART_MENSAL = StructType([
    StructField("abertura_mes", DoubleType()),
    StructField("fechamento_mes", DoubleType()),
    StructField("maxima_mes", DoubleType()),
    StructField("minima_mes", DoubleType()),
    StructField("volume_total", LongType()),
    StructField("dias_pregao", IntegerType()),
    StructField("variacao_mes_pct", DoubleType()),
    StructField("run_id_calculo", StringType()),
    StructField("calculado_em", TimestampType()),
    StructField("symbol", StringType()),
    StructField("ano_mes", StringType()),
])
