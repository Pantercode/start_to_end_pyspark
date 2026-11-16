"""Cotações diárias Alpha Vantage: raw >> staging >> intermediate >> marts.

Todas as tasks recebem o run_id do Airflow. Com isso dá para dar clear em uma
task isolada sem refazer as anteriores.
"""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

COMANDO = "cd /opt/projeto && python -m pipeline.main --etapa {etapa} --run-id '{{{{ run_id }}}}'"

with DAG(
    dag_id="cotacoes_alpha_vantage",
    description="Cotações diárias da Alpha Vantage em camadas raw/staging/intermediate/marts",
    start_date=datetime(2026, 1, 1),
    schedule="0 22 * * 1-5",  # dias úteis, após o fechamento do mercado americano
    catchup=False,
    max_active_runs=1,  # o controle incremental depende de uma execução por vez
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["pyspark", "alpha_vantage"],
) as dag:
    tarefas = [
        BashOperator(task_id=etapa, bash_command=COMANDO.format(etapa=etapa))
        for etapa in ["raw", "staging", "intermediate", "marts"]
    ]

    for anterior, proxima in zip(tarefas, tarefas[1:]):
        anterior >> proxima
