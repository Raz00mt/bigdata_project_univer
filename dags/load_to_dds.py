from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator

import logging

logger = logging.getLogger("dds_logger")
logger.setLevel(logging.INFO)

POSTGRES_CONN_ID = "postgres_dwh"

SA_TYPE = "sa.equipment_type"
SA_EQUIPMENT = "sa.equipment"
SA_SENSOR = "sa.sensor_data"

def log_table_count(table_fqn: str, label: str):
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    n = hook.get_first(f"SELECT COUNT(*) FROM {table_fqn};")[0]
    logger.info(f"[{label}] {table_fqn} rows = {n}")

with DAG(
    dag_id="transform_sa_to_dds",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["transform", "dds", "postgres"],
) as dag:

    # 1) Подготовка схемы DDS
    dds_prepare = SQLExecuteQueryOperator(
        task_id="dds_prepare_schema",
        conn_id=POSTGRES_CONN_ID,
        sql="""
        CREATE SCHEMA IF NOT EXISTS dds;
        """,
    )

    # 2) Перегрузка справочника типов оборудования (как есть)
    dds_load_equipment_type = SQLExecuteQueryOperator(
        task_id="dds_load_equipment_type",
        conn_id=POSTGRES_CONN_ID,
        sql=f"""
        DROP TABLE IF EXISTS dds.d_equipment_type;
        CREATE TABLE dds.d_equipment_type AS
        SELECT *
        FROM {SA_TYPE};
        """,
    )

    # 3) Перегрузка справочника оборудования (как есть)
    dds_load_equipment = SQLExecuteQueryOperator(
        task_id="dds_load_equipment",
        conn_id=POSTGRES_CONN_ID,
        sql=f"""
        DROP TABLE IF EXISTS dds.d_equipment;
        CREATE TABLE dds.d_equipment AS
        SELECT *
        FROM {SA_EQUIPMENT};
        """,
    )

    # 4) Очистка и типизация sensor_data -> DDS
    dds_load_sensor = SQLExecuteQueryOperator(
        task_id="dds_load_sensor_data",
        conn_id=POSTGRES_CONN_ID,
        sql=f"""
        DROP TABLE IF EXISTS dds.f_sensor_data;

        CREATE TABLE dds.f_sensor_data AS
        WITH src AS (
            SELECT
                report_dt    AS report_dt_raw,
                TRIM(temperature)  AS temperature_raw,
                TRIM(pressure)     AS pressure_raw,
                TRIM(vibration)    AS vibration_raw,
                TRIM(humidity)     AS humidity_raw,
                TRIM(equipment_id) AS equipment_id_raw,
                faulty       AS faulty_raw
            FROM sa.sensor_data
        ),
        typed AS (
            SELECT

                report_dt_raw::date AS report_dt,

                equipment_id_raw AS equipment_id,

                ABS(NULLIF(REPLACE(regexp_replace(COALESCE(temperature_raw,''), '[^0-9,.\-]+', '', 'g'), ',', '.'), '')::numeric) AS temperature,
                ABS(NULLIF(REPLACE(regexp_replace(COALESCE(pressure_raw,''),    '[^0-9,.\-]+', '', 'g'), ',', '.'), '')::numeric) AS pressure,
                ABS(NULLIF(REPLACE(regexp_replace(COALESCE(vibration_raw,''),   '[^0-9,.\-]+', '', 'g'), ',', '.'), '')::numeric) AS vibration,
                ABS(NULLIF(REPLACE(regexp_replace(COALESCE(humidity_raw,''),    '[^0-9,.\-]+', '', 'g'), ',', '.'), '')::numeric) AS humidity,

                faulty_raw::int AS faulty
            FROM src
        ),
        no_nulls AS (
            -- берём только полностью заполненные строки
            SELECT *
            FROM typed
            WHERE report_dt   IS NOT NULL
            AND equipment_id IS NOT NULL
            AND temperature IS NOT NULL
            AND pressure    IS NOT NULL
            AND vibration   IS NOT NULL
            AND humidity    IS NOT NULL
            AND faulty      IS NOT NULL
        ),
        dedup AS (
            -- если по одному оборудованию в один день пришло несколько записей,
            -- агрегируем (среднее по метрикам, max по faulty)
            SELECT
                report_dt,
                equipment_id,
                AVG(temperature) AS temperature,
                AVG(pressure)    AS pressure,
                AVG(vibration)   AS vibration,
                AVG(humidity)    AS humidity,
                MAX(faulty)      AS faulty
            FROM no_nulls
            GROUP BY report_dt, equipment_id
        )
        SELECT
            report_dt, temperature, pressure, vibration, humidity, equipment_id, faulty
        FROM dedup;
        """
    )

    log_sa_sensor = PythonOperator(
    task_id="log_sa_sensor_count",
    python_callable=log_table_count,
    op_kwargs={"table_fqn": "sa.sensor_data", "label": "BEFORE"},
    )

    log_dds_sensor = PythonOperator(
    task_id="log_dds_sensor_count",
    python_callable=log_table_count,
    op_kwargs={"table_fqn": "dds.f_sensor_data", "label": "AFTER"},
    )

    # зависимости
    dds_prepare >> dds_load_equipment_type >> dds_load_equipment >> log_sa_sensor >> dds_load_sensor >> log_dds_sensor

