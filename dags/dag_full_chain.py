from airflow import DAG
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime

with DAG(
    dag_id="run_full_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["trigger"],
) as dag:

    extract = TriggerDagRunOperator(
        task_id="extract_data",
        trigger_dag_id="load_sa_data",
    )

    transform = TriggerDagRunOperator(
        task_id="transform_data",
        trigger_dag_id="transform_sa_to_dds",
    )

    dm = TriggerDagRunOperator(
        task_id="build_dm",
        trigger_dag_id="load_dm",
    )

    extract >> transform >> dm