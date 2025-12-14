from datetime import datetime
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

POSTGRES_CONN_ID = "postgres_dwh"

# -------------------------
# MART 1: динамика метрик по оборудованию за месяц
# -------------------------
DM_MART_1_SQL = """
DROP TABLE IF EXISTS dm.dm_equipment_metrics_monthly;

CREATE TABLE dm.dm_equipment_metrics_monthly AS
SELECT
    date_trunc('month', s.report_dt)::date,
    s.equipment_id,
    e.equipment_name,
    e.type_id,
    t.equipment_type,
    AVG(s.temperature) AS avg_temperature,
    AVG(s.pressure)    AS avg_pressure,
    AVG(s.vibration)   AS avg_vibration,
    AVG(s.humidity)    AS avg_humidity,
    SUM(CASE WHEN s.faulty = 1 THEN 1 ELSE 0 END) AS faulty_cnt
FROM dds.f_sensor_data s
JOIN dds.d_equipment e
  ON e.equipment_id = s.equipment_id
JOIN dds.d_equipment_type t
  ON t.id = e.type_id
GROUP BY
    date_trunc('month', s.report_dt), s.equipment_id, e.equipment_name, e.type_id, t.equipment_type;
"""

# -------------------------
# MART 2: рейтинг оборудования по "проблемности" за весь период
# -------------------------
DM_MART_2_SQL = """
DROP TABLE IF EXISTS dm.dm_equipment_health_rank;

CREATE TABLE dm.dm_equipment_health_rank AS
WITH base AS (
  SELECT
    s.report_dt,
    s.equipment_id,
    e.equipment_name,
    e.type_id,
    t.equipment_type,
    s.temperature,
    s.pressure,
    s.vibration,
    s.humidity,
    s.faulty
  FROM dds.f_sensor_data s
  JOIN dds.d_equipment e ON e.equipment_id = s.equipment_id
  JOIN dds.d_equipment_type t ON t.id = e.type_id
)
SELECT
  equipment_id,
  equipment_name,
  type_id,
  equipment_type,
  MIN(report_dt) AS date_from,
  MAX(report_dt) AS date_to,
  COUNT(*) AS total_days,
  SUM(CASE WHEN faulty = 1 THEN 1 ELSE 0 END) AS faulty_days,
  ROUND(AVG(faulty::numeric), 4) AS faulty_rate,
  AVG(temperature) AS avg_temperature,
  AVG(pressure)    AS avg_pressure,
  AVG(vibration)   AS avg_vibration,
  AVG(humidity)    AS avg_humidity,
  MAX(vibration) AS max_vibration,
  percentile_cont(0.95) WITHIN GROUP (ORDER BY vibration) AS p95_vibration
FROM base
where date_trunc('month', report_dt) = '2024-11-01'
GROUP BY equipment_id, equipment_name, type_id, equipment_type;
"""

with DAG(
    dag_id="load_dm",
    start_date=datetime(2024, 1, 1),
    schedule=None,  
    catchup=False,
    tags=["dm", "transform", "grafana"],
) as dag:

    prepare_dm_schema = SQLExecuteQueryOperator(
        task_id="prepare_dm_schema",
        conn_id=POSTGRES_CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS dm;",
    )

    build_view = SQLExecuteQueryOperator(
            task_id="build_view",
            conn_id=POSTGRES_CONN_ID,
            sql="""
            drop view if exists dm.v_curr_metrics;

            create or replace view dm.v_curr_metrics
            as with dt as(
                select max(report_dt) as report_dt
                from dds.f_sensor_data fsd 
            ) 
            select fsd.report_dt, temperature, pressure, vibration, humidity, de.equipment_name, t.equipment_type
            from dds.f_sensor_data fsd 
            join dt
            on dt.report_dt = fsd.report_dt
            join dds.d_equipment de
            on fsd.equipment_id = de.equipment_id 
            join dds.d_equipment_type t
            on t.id = de.type_id
            ;
            """,
        )

    build_dm1 = SQLExecuteQueryOperator(
            task_id="build_dm1",
            conn_id=POSTGRES_CONN_ID,
            sql=DM_MART_1_SQL,
        )

    build_dm2 = SQLExecuteQueryOperator(
            task_id="build_dm2",
            conn_id=POSTGRES_CONN_ID,
            sql=DM_MART_2_SQL,
        )


    # витрины можно строить параллельно после подготовки схемы
    prepare_dm_schema >>  build_view
    build_view >> build_dm1 
    build_view >> build_dm2 
