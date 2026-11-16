"""Gera um cenário com erro em pasta temporária para ver quarentena e controle."""
import tempfile
from pathlib import Path

from conftest import payload
from pipeline import schemas
from pipeline.config import Caminhos
from pipeline.intermediate import executar_intermediate
from pipeline.raw import salvar_raw
from pipeline.spark import criar_spark, ler_tabela
from pipeline.staging import executar_staging

spark = criar_spark("demo")
spark.sparkContext.setLogLevel("ERROR")
cam = Caminhos(Path(tempfile.mkdtemp()))

execucoes = {
    "run1": {"2025-01-02": (10, 12, 9, 11, 100), "2025-01-03": (11, 10, 12, 11, 100),
             "2025-01-06": ("abc", 14, 11, 13, -5)},
    "run2": {"2025-01-02": (10, 12, 9, 11, 100), "2025-01-03": (11, 13, 10, 12, 100),
             "2025-01-06": (12, 14, 11, 13, 100)},
}
for run_id, dias in execucoes.items():
    salvar_raw(cam, run_id, "IBM", payload(dias))
    executar_staging(spark, cam, run_id)
    executar_intermediate(spark, cam, run_id)

print("\n=== intermediate.int_quarentena ===")
ler_tabela(spark, cam.int_quarentena, schemas.INT_QUARENTENA).orderBy("data_texto").show(truncate=False)
print("=== controle.controle_processamento ===")
ler_tabela(spark, cam.controle, schemas.CONTROLE).orderBy("data_pregao", "run_id").show(truncate=False)
print("=== intermediate.int_cotacoes_validadas ===")
ler_tabela(spark, cam.int_cotacoes, schemas.INT_COTACOES).orderBy("data_pregao").show(truncate=False)
