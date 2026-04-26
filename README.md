# Data Lakehouse Pipeline

A production-style data lakehouse built with Apache Spark, Delta Lake, and Apache Airflow. Ingests data from multiple sources, processes it through Bronze → Silver → Gold layers, and exposes analytics via Metabase.

## Architecture

```
Sources (CSV, JSON) → Bronze (raw) → Silver (clean) → Gold (aggregated) → Metabase
```

Airflow orchestrates the entire pipeline on a daily schedule.

## Tech Stack

- **Apache Spark 3.5** — distributed data processing
- **Delta Lake** — versioned, ACID-compliant storage layer
- **Apache Airflow 3** — pipeline orchestration and scheduling
- **Metabase** — BI dashboard on top of Gold tables
- **Docker Compose** — runs Spark cluster locally

## Project Structure

```
data-lakehouse/
├── docker-compose.yml        # Spark master, worker, Airflow, Metabase
├── dags/
│   └── lakehouse_dag.py      # Airflow DAG: Bronze → Silver → Gold
├── spark_jobs/
│   ├── ingest.py             # Reads CSV/JSON → writes Bronze Delta tables
│   ├── transform.py          # Cleans Bronze → writes Silver Delta tables
│   └── aggregate.py          # Aggregates Silver → writes Gold Delta tables
├── data/
│   ├── raw/
│   │   ├── generate_data.py  # Generates fake orders and users
│   │   ├── orders.csv        # 500 fake e-commerce orders
│   │   └── users.json        # 20 fake users
│   └── lake/
│       ├── bronze/           # Raw Delta tables
│       ├── silver/           # Cleaned and joined Delta tables
│       └── gold/             # Aggregated analytics tables
└── README.md
```

## The Bronze / Silver / Gold Pattern

| Layer | Contents | Description |
|---|---|---|
| Bronze | `orders`, `users` | Raw data as ingested, never modified |
| Silver | `orders_enriched` | Cleaned, cast, joined with user data |
| Gold | `revenue_by_product`, `revenue_by_country` | Aggregated, analytics-ready |

## How to Run

### 1. Start infrastructure

```bash
docker compose up -d spark-master spark-worker
```

### 2. Generate source data

```bash
cd data/raw
pip install faker
python3 generate_data.py
cd ../..
```

### 3. Run the pipeline

```bash
# Bronze layer
docker exec data-lakehouse-spark-master-1 \
  /opt/spark/bin/spark-submit \
  --packages io.delta:delta-spark_2.12:3.1.0 \
  --master spark://spark-master:7077 \
  /opt/spark_jobs/ingest.py

# Silver layer
docker exec data-lakehouse-spark-master-1 \
  /opt/spark/bin/spark-submit \
  --packages io.delta:delta-spark_2.12:3.1.0 \
  --master spark://spark-master:7077 \
  /opt/spark_jobs/transform.py

# Gold layer
docker exec data-lakehouse-spark-master-1 \
  /opt/spark/bin/spark-submit \
  --packages io.delta:delta-spark_2.12:3.1.0 \
  --master spark://spark-master:7077 \
  /opt/spark_jobs/aggregate.py
```

### 4. Monitor via Spark UI

Open `http://localhost:8080` to see running and completed applications.

### 5. Run with Airflow (optional)

```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
source venv/bin/activate
airflow api-server --port 8081 &
airflow scheduler &
airflow dag-processor
```

Open `http://localhost:8081` and trigger `lakehouse_pipeline`.

## Sample Gold Output

```
+------------+------------+----------+-------------+
|   product  |total_orders|units_sold|total_revenue|
+------------+------------+----------+-------------+
|     LAPTOP |         98 |      245 |   187432.50 |
|    MONITOR |         87 |      198 |   143210.80 |
|      PHONE |         95 |      221 |   112341.20 |
| HEADPHONES |         82 |      189 |    54326.70 |
|   KEYBOARD |         78 |      167 |    23456.40 |
+------------+------------+----------+-------------+
```

## Key Concepts

- **Delta Lake** — adds ACID transactions and time travel to plain file storage
- **Bronze/Silver/Gold** — data quality increases at each layer; Bronze is never overwritten
- **Spark distributed processing** — jobs split across master and worker nodes
- **Airflow DAG** — `ingest >> transform >> aggregate` dependency chain ensures correct order