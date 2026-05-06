"""
Smart City Traffic — Nightly Peak Report DAG
============================================
Schedule: daily at midnight

Tasks
-----
1. validate_data      — Check that today's traffic_raw data exists
2. compute_peak_hours — Find peak traffic hour per junction
3. generate_report    — Write CSV report to /opt/airflow/reports/
4. save_to_db         — Persist report rows to traffic_reports table
"""

import os
import csv
import logging
from datetime import datetime, timedelta

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

DB_CONN = {
    "host":     "postgres",
    "dbname":   "traffic",
    "user":     "user",
    "password": "password",
    "port":     5432,
}

REPORTS_DIR = "/opt/airflow/reports"

default_args = {
    "owner":          "airflow",
    "retries":        1,
    "retry_delay":    timedelta(minutes=5),
    "email_on_failure": False,
}


# ---------------------------------------------------------------------------
# Task 1 — Validate that data exists for the reporting date
# ---------------------------------------------------------------------------
def validate_data(**context):
    report_date = context["ds"]  # YYYY-MM-DD of the DAG run (previous day for @daily)
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(*) FROM traffic_raw WHERE DATE(event_time) = %s",
        (report_date,)
    )
    row_count = cur.fetchone()[0]
    cur.close()
    conn.close()

    log.info(f"[validate] Found {row_count} raw records for {report_date}")
    if row_count == 0:
        raise ValueError(
            f"No traffic_raw data found for {report_date}. "
            "Ensure the Spark streaming job is running."
        )
    return row_count


# ---------------------------------------------------------------------------
# Task 2 — Compute peak traffic hour per junction
# ---------------------------------------------------------------------------
def compute_peak_hours(**context):
    report_date = context["ds"]
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()

    # Aggregate by junction + hour, pick the busiest hour per junction
    cur.execute("""
        WITH hourly AS (
            SELECT
                sensor_id,
                EXTRACT(HOUR FROM event_time)::INTEGER   AS hour,
                SUM(vehicle_count)                       AS total_vehicles,
                ROUND(AVG(avg_speed)::NUMERIC, 2)        AS mean_speed,
                COUNT(*)                                 AS readings
            FROM traffic_raw
            WHERE DATE(event_time) = %s
            GROUP BY sensor_id, EXTRACT(HOUR FROM event_time)
        ),
        ranked AS (
            SELECT *,
                   RANK() OVER (PARTITION BY sensor_id ORDER BY total_vehicles DESC) AS rnk
            FROM hourly
        )
        SELECT sensor_id, hour, total_vehicles, mean_speed, readings
        FROM ranked
        WHERE rnk = 1
        ORDER BY sensor_id
    """, (report_date,))

    rows = cur.fetchall()
    cur.close()
    conn.close()

    peak_data = []
    for sensor_id, hour, total_vehicles, mean_speed, readings in rows:
        # Police needed when: avg speed during peak hour is critically low
        # or vehicle count is very high with slow speed
        congestion_index = round(total_vehicles / max(float(mean_speed), 1.0), 2)
        needs_police = (float(mean_speed) < 20.0) or (congestion_index > 2.5)

        peak_data.append({
            "sensor_id":       sensor_id,
            "peak_hour":       int(hour),
            "total_vehicles":  int(total_vehicles),
            "avg_speed":       float(mean_speed),
            "readings":        int(readings),
            "congestion_index": congestion_index,
            "needs_police":    needs_police,
        })
        log.info(
            f"[peak] {sensor_id}  peak={hour}:00  vehicles={total_vehicles}"
            f"  speed={mean_speed} km/h  CI={congestion_index}  police={'YES' if needs_police else 'NO'}"
        )

    # Push to XCom for downstream tasks
    context["ti"].xcom_push(key="peak_data", value=peak_data)
    return peak_data


# ---------------------------------------------------------------------------
# Task 3 — Generate CSV report
# ---------------------------------------------------------------------------
def generate_report(**context):
    report_date = context["ds"]
    peak_data   = context["ti"].xcom_pull(key="peak_data", task_ids="compute_peak_hours")

    os.makedirs(REPORTS_DIR, exist_ok=True)
    report_path = os.path.join(REPORTS_DIR, f"traffic_report_{report_date}.csv")

    with open(report_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "Junction", "Peak Hour", "Total Vehicles",
            "Avg Speed (km/h)", "Congestion Index", "Police Needed"
        ])
        writer.writeheader()
        for row in peak_data:
            writer.writerow({
                "Junction":          row["sensor_id"],
                "Peak Hour":         f"{row['peak_hour']:02d}:00 – {row['peak_hour']+1:02d}:00",
                "Total Vehicles":    row["total_vehicles"],
                "Avg Speed (km/h)":  row["avg_speed"],
                "Congestion Index":  row["congestion_index"],
                "Police Needed":     "YES" if row["needs_police"] else "NO",
            })

    # Print a summary to Airflow logs
    log.info(f"\n{'='*60}")
    log.info(f"  TRAFFIC REPORT — {report_date}")
    log.info(f"{'='*60}")
    log.info(f"{'Junction':<10} {'Peak Hour':<15} {'Vehicles':<10} {'Speed':<10} {'CI':<8} {'Police'}")
    log.info(f"{'-'*60}")
    for row in peak_data:
        log.info(
            f"{row['sensor_id']:<10} "
            f"{row['peak_hour']:02d}:00–{row['peak_hour']+1:02d}:00   "
            f"{row['total_vehicles']:<10} "
            f"{row['avg_speed']:<10} "
            f"{row['congestion_index']:<8} "
            f"{'*** YES ***' if row['needs_police'] else 'no'}"
        )
    log.info(f"{'='*60}")
    log.info(f"Report saved → {report_path}")

    return report_path


# ---------------------------------------------------------------------------
# Task 4 — Persist results to traffic_reports table
# ---------------------------------------------------------------------------
def save_to_db(**context):
    report_date = context["ds"]
    peak_data   = context["ti"].xcom_pull(key="peak_data", task_ids="compute_peak_hours")

    conn = psycopg2.connect(**DB_CONN)
    cur  = conn.cursor()
    for row in peak_data:
        cur.execute("""
            INSERT INTO traffic_reports
                (report_date, sensor_id, peak_hour, total_vehicles, avg_speed, congestion_index, needs_police)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (report_date, sensor_id) DO UPDATE SET
                peak_hour        = EXCLUDED.peak_hour,
                total_vehicles   = EXCLUDED.total_vehicles,
                avg_speed        = EXCLUDED.avg_speed,
                congestion_index = EXCLUDED.congestion_index,
                needs_police     = EXCLUDED.needs_police
        """, (
            report_date,
            row["sensor_id"],
            row["peak_hour"],
            row["total_vehicles"],
            row["avg_speed"],
            row["congestion_index"],
            row["needs_police"],
        ))
    conn.commit()
    cur.close()
    conn.close()
    log.info(f"[save_to_db] Saved {len(peak_data)} rows to traffic_reports for {report_date}")


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="smart_city_traffic_report",
    description="Nightly peak traffic analysis and police deployment recommendation",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["traffic", "smart-city", "batch"],
) as dag:

    t1 = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
        provide_context=True,
    )

    t2 = PythonOperator(
        task_id="compute_peak_hours",
        python_callable=compute_peak_hours,
        provide_context=True,
    )

    t3 = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
        provide_context=True,
    )

    t4 = PythonOperator(
        task_id="save_to_db",
        python_callable=save_to_db,
        provide_context=True,
    )

    t1 >> t2 >> [t3, t4]
