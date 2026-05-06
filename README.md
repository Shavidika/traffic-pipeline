# Smart City Traffic & Congestion Pipeline

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         SPEED LAYER (Real-Time)                      │
│                                                                       │
│  [producer/producer.py]                                               │
│   Python sensor simulator                                             │
│   4 junctions (J1–J4)                                                │
│   1 reading/sec · occasional critical events (speed < 10 km/h)       │
│          │                                                            │
│          ▼  localhost:29092                                           │
│  ┌──────────────────┐                                                 │
│  │  Kafka           │  topic: traffic-data                           │
│  │  (Confluent 7.4) │  topic: critical-traffic (alert sink)          │
│  └────────┬─────────┘                                                 │
│           │  kafka:9092 (internal)                                    │
│           ▼                                                           │
│  ┌──────────────────────────────────────────────────────┐            │
│  │  Spark Structured Streaming  (spark/streaming_job.py) │            │
│  │                                                        │            │
│  │  Stream 1 ── raw readings ──────────────────────────► PostgreSQL  │
│  │                                                  traffic_raw       │
│  │  Stream 2 ── 5-min tumbling windows                               │
│  │              Congestion Index = vehicles / speed ───► PostgreSQL  │
│  │                                                  traffic_aggregated│
│  │  Stream 3 ── avg_speed < 10 km/h alerts                           │
│  │              ├─────────────────────────────────────► PostgreSQL  │
│  │              │                               traffic_alerts        │
│  │              └──────────────────────────────► Kafka               │
│  │                                         critical-traffic topic     │
│  └──────────────────────────────────────────────────────┘            │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│                         BATCH LAYER (Nightly)                        │
│                                                                       │
│  ┌──────────────────────────────────────────────────────┐            │
│  │  Apache Airflow DAG: smart_city_traffic_report        │            │
│  │  Schedule: @daily (midnight)                          │            │
│  │                                                        │            │
│  │  validate_data → compute_peak_hours                   │            │
│  │                        ├── generate_report ─────────► CSV file   │
│  │                        └── save_to_db ──────────────► PostgreSQL │
│  │                                               traffic_reports      │
│  └──────────────────────────────────────────────────────┘            │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack & Justification

| Component | Technology | Why |
|---|---|---|
| **Ingestion** | Apache Kafka (Confluent 7.4) | Decouples producers from consumers; handles burst traffic; topic partitioning supports multi-junction parallelism |
| **Stream Processing** | Apache Spark 3.5 (Structured Streaming) | Stateful windowed aggregations with watermarking handle late-arriving sensor data; native Kafka & JDBC connectors reduce boilerplate |
| **Orchestration** | Apache Airflow 2.9 | DAG-based dependency management ensures the nightly report runs only after data validation passes; XCom enables inter-task communication |
| **Storage** | PostgreSQL 13 | Relational model suits both raw time-series and structured reports; JDBC support is first-class in Spark |
| **Containerisation** | Docker Compose | Reproducible, single-command setup for the entire 8-service stack |

**Event Time vs Processing Time:**
Spark Structured Streaming uses **event time** (`timestamp` field from the sensor JSON) for windowing, not processing/ingestion time. A 10-minute watermark allows late-arriving messages to be included in their correct window before the window is finalised and written to PostgreSQL. This is critical for IoT sensors which can have network delays.

---

## Project Structure

```
traffic-pipeline/
├── docker-compose.yml          # Full 8-service stack definition
├── producer/
│   └── producer.py             # Sensor simulator (Kafka producer)
├── spark/
│   └── streaming_job.py        # Spark Structured Streaming job (3 queries)
├── airflow/
│   ├── dags/
│   │   └── traffic_dag.py      # Nightly Airflow DAG (4 tasks)
│   └── reports/                # Generated CSV reports land here
├── init-db/
│   └── init.sql                # PostgreSQL schema (4 tables)
└── README.md
```

---

## Prerequisites

- **Docker Desktop** installed and running (≥ 4 GB RAM allocated recommended)
- **Python 3.9+** with `pip` (for the local producer only)
- **`kafka-python` package** — install once:

```bash
pip install kafka-python
```

---

## Running the Stack

### Step 1 — Start all services

```bash
cd traffic-pipeline
docker compose up -d
```

This starts 8 services in the correct dependency order:

| Service | Role | Startup order |
|---|---|---|
| `zookeeper` | Kafka coordination | 1st |
| `kafka` | Message broker | 2nd |
| `postgres` | Database | 2nd |
| `kafka-setup` | Creates `traffic-data` and `critical-traffic` topics | 3rd |
| `db-init` | Creates the 4 PostgreSQL tables | 3rd |
| `spark` | Spark master | 2nd |
| `spark-worker` | Spark worker node | 4th |
| `spark-submit` | Submits the streaming job | 4th |
| `airflow-init` | Runs DB migration + creates admin user | 4th |
| `airflow-webserver` | Airflow UI | 5th |
| `airflow-scheduler` | Triggers DAG runs | 5th |

### Step 2 — Verify everything is up

```bash
docker compose ps
```

All long-running services should show `Up`. The one-shot services (`db-init`, `kafka-setup`, `airflow-init`) will show `Exited (0)` — that is correct, they ran successfully and stopped.

```
traffic-pipeline-airflow-scheduler-1   Up
traffic-pipeline-airflow-webserver-1   Up    0.0.0.0:8081->8080/tcp
traffic-pipeline-kafka-1               Up    0.0.0.0:29092->29092/tcp
traffic-pipeline-postgres-1            Up    0.0.0.0:5432->5432/tcp  (healthy)
traffic-pipeline-spark-1               Up    0.0.0.0:8080->8080/tcp
traffic-pipeline-spark-submit-1        Up
traffic-pipeline-spark-worker-1        Up
traffic-pipeline-zookeeper-1           Up
```

> **Note:** `spark-submit` downloads Kafka and PostgreSQL JARs from Maven Central on **first run** — this takes ~60 seconds. It has `restart: on-failure` so it will retry automatically if Kafka isn't ready yet.

---

## Running the Producer

The producer runs **outside Docker** on your local machine and sends sensor data to Kafka at `localhost:29092`.

```bash
# From the project root
python producer/producer.py
```

**What you'll see:**

```
[PRODUCER] Connected to Kafka at localhost:29092
[PRODUCER] Publishing to topic 'traffic-data' | Critical alert every ~15 messages

[normal ] sensor=J3  vehicles=28  speed=45 km/h  ts=2026-05-06T22:15:01.234
[normal ] sensor=J1  vehicles=12  speed=33 km/h  ts=2026-05-06T22:15:02.235
...
[CRITICAL] sensor=J2  vehicles=47  speed= 6 km/h  ts=2026-05-06T22:15:16.240
...
```

- Every **1 second** a reading is published to the `traffic-data` Kafka topic
- Every **15 messages**, a critical-speed event (avg_speed < 10 km/h, high vehicle count) is injected
- Press `Ctrl+C` to stop

---

## Accessing the Database

### Option A — psql via Docker (no local install needed)

```bash
docker exec -it traffic-pipeline-postgres-1 psql -U user -d traffic
```

You are now in an interactive PostgreSQL session. Try:

```sql
-- See all tables
\dt

-- Last 10 raw readings
SELECT * FROM traffic_raw ORDER BY ingested_at DESC LIMIT 10;

-- Current alerts (critical speed events)
SELECT * FROM traffic_alerts ORDER BY created_at DESC LIMIT 10;

-- Latest 5-minute window aggregations with Congestion Index
SELECT sensor_id, window_start, window_end,
       round(avg_vehicle_count::numeric, 1) AS vehicles,
       round(avg_speed::numeric, 1)         AS speed_kmh,
       congestion_index
FROM traffic_aggregated
ORDER BY window_start DESC LIMIT 20;

-- All generated nightly reports
SELECT * FROM traffic_reports ORDER BY report_date DESC, sensor_id;

-- Exit psql
\q
```

### Option B — Connect from a DB client (TablePlus, DBeaver, DataGrip, etc.)

| Field | Value |
|---|---|
| Host | `localhost` |
| Port | `5432` |
| Database | `traffic` |
| Username | `user` |
| Password | `password` |

### Option C — Quick query from your terminal

```bash
# Count raw readings collected so far
docker exec traffic-pipeline-postgres-1 psql -U user -d traffic \
  -c "SELECT COUNT(*) as total_readings FROM traffic_raw;"

# See all critical alerts
docker exec traffic-pipeline-postgres-1 psql -U user -d traffic \
  -c "SELECT sensor_id, event_time, avg_speed FROM traffic_alerts ORDER BY event_time DESC;"

# See the nightly report
docker exec traffic-pipeline-postgres-1 psql -U user -d traffic \
  -c "SELECT * FROM traffic_reports ORDER BY report_date DESC;"
```

---

## Monitoring the Pipeline

### Spark Master UI — http://localhost:8080

Shows the streaming application, workers, and job status. Under **Running Applications**, click the app to see the 3 active streaming queries.

### Airflow UI — http://localhost:8081

**Login:** `admin` / `admin`

- Shows the `smart_city_traffic_report` DAG
- Green circles = successful task runs
- Click any task → **Log** to read detailed output

### Kafka topics (from terminal)

```bash
# List all topics
docker exec traffic-pipeline-kafka-1 kafka-topics \
  --bootstrap-server localhost:9092 --list

# Watch live messages arriving on traffic-data
docker exec traffic-pipeline-kafka-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic traffic-data \
  --from-beginning

# Watch critical alerts
docker exec traffic-pipeline-kafka-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic critical-traffic \
  --from-beginning
```

### Spark streaming logs

```bash
docker logs -f traffic-pipeline-spark-submit-1
```

You will see output like:

```
[SPARK] All streaming queries started. Awaiting termination...
[ALERT] Batch 12: 1 critical speed event(s) detected → writing to traffic_alerts
[WINDOW] Batch 4: writing 3 aggregated window(s) to traffic_aggregated
```

---

## Getting Generated Reports

Reports are CSV files written to `airflow/reports/` in the project directory.

### Find reports on your local machine

```bash
ls -lh airflow/reports/
```

Output example:
```
-rw-r--r-- traffic_report_2026-05-06.csv
```

### Open a report

```bash
cat airflow/reports/traffic_report_2026-05-06.csv
```

**Sample output:**

```
Junction,Peak Hour,Total Vehicles,Avg Speed (km/h),Congestion Index,Police Needed
J1,23:00 – 24:00,1383,31.91,43.34,YES
J2,23:00 – 24:00,1137,36.51,31.14,YES
J3,23:00 – 24:00,1213,38.0,31.92,YES
J4,23:00 – 24:00,1686,32.26,52.26,YES
```

**Column meanings:**

| Column | Description |
|---|---|
| Junction | Sensor ID (J1–J4 = 4 Colombo intersections) |
| Peak Hour | Hour with highest total vehicle count |
| Total Vehicles | Sum of all vehicle counts during peak hour |
| Avg Speed (km/h) | Mean speed across all readings in peak hour |
| Congestion Index | `total_vehicles ÷ avg_speed` — higher = more congested |
| Police Needed | YES if avg speed < 20 km/h OR Congestion Index > 2.5 |

Reports are also stored in the `traffic_reports` database table for programmatic access.

---

## Triggering the Airflow Report Manually

The DAG runs automatically at midnight every night. To trigger it immediately for testing:

### Via the Airflow UI

1. Go to **http://localhost:8081**
2. Log in with `admin` / `admin`
3. Find the DAG `smart_city_traffic_report`
4. Click the **play button** (▶) on the right → **Trigger DAG**
5. Watch the task circles turn green: `validate_data → compute_peak_hours → generate_report + save_to_db`
6. Check `airflow/reports/` for the new CSV file

### Via the command line

```bash
docker exec traffic-pipeline-airflow-scheduler-1 \
  airflow dags trigger smart_city_traffic_report
```

> **Note:** `validate_data` will fail if no records exist in `traffic_raw` for the current date. Run the producer for at least a minute before triggering the DAG.

---

## How the Data Flows

### Real-time path (seconds latency)

```
producer.py publishes JSON every 1 second
    ↓
Kafka topic: traffic-data
    ↓
Spark Stream 1 (foreachBatch):
    - Every micro-batch, writes all readings → traffic_raw
    - Filters avg_speed < 10 → writes to traffic_alerts
    ↓
Spark Stream 2 (5-min tumbling window, event time):
    - Groups by sensor_id + 5-min window
    - Computes: avg_vehicle_count, avg_speed, reading_count
    - Computes: Congestion Index = avg_vehicle_count / max(avg_speed, 1.0)
    - Writes → traffic_aggregated
    ↓
Spark Stream 3 (alert forward):
    - Filters avg_speed < 10
    - Writes JSON → Kafka topic: critical-traffic
```

### Batch path (daily)

```
Airflow DAG triggers at midnight
    ↓
Task 1 — validate_data:
    Counts traffic_raw rows for yesterday. Fails fast if 0 rows.
    ↓
Task 2 — compute_peak_hours:
    SQL: groups traffic_raw by sensor_id + hour, ranks by total vehicles
    Picks the busiest hour per junction. Pushes result via XCom.
    ↓
Task 3 — generate_report (parallel):
    Reads XCom result, writes CSV to airflow/reports/traffic_report_YYYY-MM-DD.csv
    Logs a formatted table to Airflow task logs
    ↓
Task 4 — save_to_db (parallel):
    Reads XCom result, upserts rows into traffic_reports table
```

---

## Database Tables Reference

### `traffic_raw`
Every sensor reading from the Kafka stream.

| Column | Type | Description |
|---|---|---|
| id | SERIAL | Auto-increment PK |
| sensor_id | VARCHAR | J1, J2, J3, or J4 |
| event_time | TIMESTAMP | Sensor timestamp (event time) |
| vehicle_count | INTEGER | Vehicles counted at junction |
| avg_speed | INTEGER | Average speed in km/h |
| ingested_at | TIMESTAMP | When Spark wrote the row |

### `traffic_aggregated`
5-minute tumbling window results.

| Column | Type | Description |
|---|---|---|
| sensor_id | VARCHAR | Junction ID |
| window_start | TIMESTAMP | Window start (event time) |
| window_end | TIMESTAMP | Window end (event time) |
| avg_vehicle_count | FLOAT | Mean vehicles per reading in window |
| avg_speed | FLOAT | Mean speed in window |
| reading_count | INTEGER | Number of readings in window |
| congestion_index | FLOAT | avg_vehicle_count ÷ max(avg_speed, 1) |

### `traffic_alerts`
Critical speed events written immediately.

| Column | Type | Description |
|---|---|---|
| sensor_id | VARCHAR | Junction that triggered the alert |
| event_time | TIMESTAMP | When the event occurred |
| vehicle_count | INTEGER | Vehicle count at time of alert |
| avg_speed | INTEGER | Speed that triggered alert (< 10 km/h) |
| alert_type | VARCHAR | Always `CRITICAL_SPEED` |

### `traffic_reports`
One row per junction per day — the nightly Airflow output.

| Column | Type | Description |
|---|---|---|
| report_date | DATE | Date of the report |
| sensor_id | VARCHAR | Junction ID |
| peak_hour | INTEGER | Hour (0–23) with most vehicles |
| total_vehicles | BIGINT | Total vehicles in peak hour |
| avg_speed | FLOAT | Mean speed during peak hour |
| congestion_index | FLOAT | Congestion severity score |
| needs_police | BOOLEAN | TRUE if police intervention recommended |

---

## Stopping the Stack

```bash
# Stop all containers (data is preserved in Docker volumes)
docker compose down

# Stop and remove all data (full clean slate)
docker compose down -v
```

---

## Troubleshooting

### `spark-submit` keeps restarting

Check the logs:
```bash
docker logs traffic-pipeline-spark-submit-1 --tail 30
```

- **Ivy/JAR download error** — first run downloads ~50 MB of JARs. Wait 60–90 seconds.
- **`UnknownTopicOrPartitionException`** — Kafka topics not ready. Run `docker compose up kafka-setup` manually.
- **`Connection refused` to Kafka** — Kafka is still starting. The `restart: on-failure` will retry automatically.

### Airflow DAG shows "no data" error

The `validate_data` task checks `traffic_raw` for rows. Start the producer and let it run for at least 30 seconds before triggering the DAG.

### Cannot connect to Kafka from producer

Make sure the stack is fully up:
```bash
docker compose ps | grep kafka
```
Kafka must show `Up` (not `Starting`). The producer connects to `localhost:29092`.

### Tables don't exist in PostgreSQL

Re-run the db-init service:
```bash
docker compose up db-init
```

### Port conflicts

If ports 8080, 8081, 5432, or 29092 are already in use on your machine, edit the `ports:` sections in `docker-compose.yml`.

---

## Quick Reference

| What | Command / URL |
|---|---|
| Start everything | `docker compose up -d` |
| Start producer | `python producer/producer.py` |
| Airflow UI | http://localhost:8081 (admin/admin) |
| Spark UI | http://localhost:8080 |
| Connect to DB | `docker exec -it traffic-pipeline-postgres-1 psql -U user -d traffic` |
| View reports | `ls airflow/reports/` |
| Trigger DAG now | Airflow UI → `smart_city_traffic_report` → ▶ Trigger |
| Watch Spark logs | `docker logs -f traffic-pipeline-spark-submit-1` |
| Stop everything | `docker compose down` |
