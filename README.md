# Orders Data Pipeline

A beginner data engineering project that sends 10,000 fictional e-commerce orders through Kafka, cleans them with Spark SQL, stores Parquet files in a local data lake, and loads them into a DuckDB warehouse.

## Pipeline

```text
Generate orders → Kafka topic → Spark SQL → Parquet data lake → DuckDB warehouse
```

## Requirements

- Docker Desktop with the WSL 2 backend
- Python 3.12
- Git

Spark runs in the official Apache Spark Docker image. The Kafka connector is downloaded when Spark runs.

## Run the project

Run these commands from the project folder in PowerShell.

### 1. Start Kafka

For the first run:

```powershell
docker run -d --name kafka -p 9092:9092 apache/kafka:4.4.0
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic orders --bootstrap-server localhost:9092
```

For later runs, start the existing Kafka container:

```powershell
docker start kafka
```

### 2. Generate and publish orders

```powershell
.\.venv\Scripts\python.exe scripts\generate_orders.py
.\.venv\Scripts\python.exe scripts\publish_orders.py
```

### 3. Process orders with Spark

```powershell
docker run --rm --network container:kafka -e HOME=/tmp -v C:/data-projects/orders-pipeline:/opt/project -w /opt/project apache/spark:4.3.0-scala2.13-java17-python3-ubuntu /opt/spark/bin/spark-submit --master "local[*]" --conf spark.jars.ivy=/tmp/.ivy2.5.2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 /opt/project/scripts/process_orders.py
```

Spark saves parsed orders to `data/lake/raw` and valid orders to `data/lake/clean`.

### 4. Load and query the warehouse

```powershell
.\.venv\Scripts\python.exe scripts\load_warehouse.py
```

This creates `data/warehouse/orders.duckdb` and prints revenue totals by city.

Generated order data, lake files, and the local warehouse are kept on your computer and excluded from Git.