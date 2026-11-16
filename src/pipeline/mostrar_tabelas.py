"""Mostra uma amostra de cada tabela: python -m pipeline.mostrar_tabelas [--linhas 5]"""
import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from pipeline import config, schemas
from pipeline.config import Caminhos
from pipeline.spark import criar_spark, ler_tabela


def mostrar_raw(cam: Caminhos, dias: int) -> None:
    arquivos = sorted(Path(cam.base, "raw", "alpha_vantage").glob("run_id=*/*.json"))
    if not arquivos:
        print("(vazio)")
        return
    arquivo = arquivos[-1]
    registro = json.loads(arquivo.read_text(encoding="utf-8"))
    serie = registro["payload"]["Time Series (Daily)"]
    registro["payload"]["Time Series (Daily)"] = dict(list(serie.items())[:dias])
    print(arquivo.relative_to(cam.base).as_posix())
    print(json.dumps(registro, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--linhas", type=int, default=5)
    parser.add_argument("--data-dir", default=str(config.DATA_DIR))
    args = parser.parse_args()
    cam = Caminhos(Path(args.data_dir))

    print("\n=== raw ===")
    mostrar_raw(cam, 2)

    spark = criar_spark("mostrar_tabelas")
    spark.sparkContext.setLogLevel("ERROR")
    tabelas = [
        ("staging.stg_cotacoes_diarias", cam.stg_cotacoes, schemas.STG_COTACOES, "data_pregao"),
        ("intermediate.int_cotacoes_validadas", cam.int_cotacoes, schemas.INT_COTACOES, "data_pregao"),
        ("intermediate.int_quarentena", cam.int_quarentena, schemas.INT_QUARENTENA, "data_texto"),
        ("controle.controle_processamento", cam.controle, schemas.CONTROLE, "data_pregao"),
        ("marts.mart_cotacoes_diarias", cam.mart_diario, schemas.MART_DIARIO, "data_pregao"),
        ("marts.mart_resumo_mensal", cam.mart_mensal, schemas.MART_MENSAL, "ano_mes"),
    ]
    for nome, caminho, schema, ordem in tabelas:
        df = ler_tabela(spark, caminho, schema)
        print(f"\n=== {nome} ({df.count()} linhas) ===")
        df.orderBy(F.col(ordem).desc(), "symbol").show(args.linhas, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
