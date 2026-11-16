"""Linha de comando do pipeline. O Airflow chama uma etapa por task, sempre com o mesmo --run-id."""
import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path

from pipeline import config
from pipeline.config import Caminhos, normalizar_run_id

ETAPAS = ["raw", "staging", "intermediate", "marts"]


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline Alpha Vantage em PySpark")
    parser.add_argument("--etapa", choices=ETAPAS + ["tudo"], default="tudo")
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S"),
                        help="identificador da execução, igual em todas as etapas")
    parser.add_argument("--symbols", default=",".join(config.SYMBOLS), help="ações separadas por vírgula")
    parser.add_argument("--data-dir", default=str(config.DATA_DIR))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    run_id = normalizar_run_id(args.run_id)
    cam = Caminhos(Path(args.data_dir))
    etapas = ETAPAS if args.etapa == "tudo" else [args.etapa]
    logging.info("run_id=%s | etapas=%s | dados em %s", run_id, etapas, cam.base)

    if "raw" in etapas:
        from pipeline.raw import executar_raw
        symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
        executar_raw(cam, run_id, symbols, config.API_KEY)

    etapas_spark = [e for e in etapas if e != "raw"]
    if not etapas_spark:
        return

    # import tardio: a etapa raw não precisa subir a JVM
    from pipeline.intermediate import executar_intermediate
    from pipeline.marts import executar_marts
    from pipeline.spark import criar_spark
    from pipeline.staging import executar_staging

    funcoes = {"staging": executar_staging, "intermediate": executar_intermediate, "marts": executar_marts}
    spark = criar_spark()
    try:
        for etapa in etapas_spark:
            funcoes[etapa](spark, cam, run_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
