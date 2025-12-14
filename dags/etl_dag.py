from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

import pandas as pd
from datetime import datetime


POSTGRES_CONN_ID = "postgres_dwh"

FILE_TYPE = "/opt/airflow/dags/data/equipment_type.csv"
FILE_EQUIPMENT = "/opt/airflow/dags/data/equipment.csv"
FILE_SENSOR = "/opt/airflow/dags/data/eam_dataset_1m.csv"  

def load_type_to_sa():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    engine = hook.get_sqlalchemy_engine()

    df = pd.read_csv(FILE_TYPE, encoding="utf-8", delimiter=';')

    df.to_sql(name="equipment_type", con=engine, schema="sa", if_exists="replace", index=False)

def load_equipment_to_sa():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    engine = hook.get_sqlalchemy_engine()

    df = pd.read_csv(FILE_EQUIPMENT, encoding="utf-8", delimiter=',')

    df.to_sql(name="equipment", con=engine, schema="sa", if_exists="replace", index=False)

def load_sensor_data_to_sa():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cur = conn.cursor()

    # если нужно перезаливать полностью
    cur.execute("TRUNCATE TABLE sa.sensor_data;")

    copy_sql = """
        COPY sa.sensor_data (report_dt, temperature, pressure, vibration, humidity, equipment_id, faulty)
        FROM STDIN WITH (FORMAT csv, HEADER true, DELIMITER ',', NULL '');
    """

    with open(FILE_SENSOR, "r", encoding="utf-8", errors="replace") as f:
        cur.copy_expert(copy_sql, f)

    conn.commit()
    cur.close()
    conn.close()


with DAG(
    dag_id="load_sa_data",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["extract", "sa", "postgres"],
):

    create_schema_and_tables = SQLExecuteQueryOperator(
        task_id="create_schema_and_tables",
        conn_id=POSTGRES_CONN_ID,
        sql="""
        CREATE SCHEMA IF NOT EXISTS sa;
        CREATE SCHEMA IF NOT EXISTS dds;
        CREATE SCHEMA IF NOT EXISTS dm;
        
        DROP TABLE IF EXISTS sa.sensor_data;

        CREATE TABLE IF NOT EXISTS sa.sensor_data (
        report_dt date,
        temperature text,
        pressure text,
        vibration text,
        humidity text,
        equipment_id text,
        faulty int
        );
        """
    )

    load_type_data_to_sa = PythonOperator(
        task_id="load_type_data_to_sa",
        python_callable=load_type_to_sa
    )

    load_equipment_data_to_sa = PythonOperator(
        task_id="load_equipment_data_to_sa",
        python_callable=load_equipment_to_sa
    )

    load_sensor = PythonOperator(
        task_id="load_equipment_sensor_data_to_sa",
        python_callable=load_sensor_data_to_sa
    )

    create_schema_and_tables >> load_type_data_to_sa >> load_equipment_data_to_sa >> load_sensor
