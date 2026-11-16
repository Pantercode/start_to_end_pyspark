"""SparkSession e leitura/escrita das tabelas."""
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def criar_spark(app: str = "pipeline_alpha_vantage") -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        # overwrite substitui só as partições presentes no DataFrame gravado
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def tabela_existe(caminho: str) -> bool:
    p = Path(caminho)
    return p.exists() and any(p.rglob("*.parquet"))


def ler_tabela(spark: SparkSession, caminho: str, schema: StructType) -> DataFrame:
    """Lê com schema fixo. Se a tabela ainda não existe, retorna DataFrame vazio."""
    if not tabela_existe(caminho):
        return spark.createDataFrame([], schema)
    return spark.read.schema(schema).parquet(caminho)


def gravar_particoes(df: DataFrame, caminho: str, particoes: list[str]) -> None:
    """Sobrescreve apenas as partições contidas no df; as demais não são tocadas."""
    df.write.mode("overwrite").partitionBy(*particoes).parquet(caminho)
