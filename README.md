# Real-Time E-Commerce Analytics Platform

This project implements a modular real-time data engineering pipeline designed to ingest, process, clean, and store streaming e-commerce transactions using Apache Kafka and PySpark Structured Streaming.

---

## Architecture Overview

```
                  ┌───────────────────────┐
                  │   Faker Generator     │
                  └──────────┬────────────┘
                             │
                             ▼
                  ┌───────────────────────┐
                  │    Kafka Producer     │
                  └──────────┬────────────┘
                             │ (orders topic)
                             ▼
                  ┌───────────────────────┐
                  │    Apache Kafka       │
                  └──────────┬────────────┘
                             │
            ┌────────────────┴────────────────┐
            ▼                                 ▼
┌───────────────────────┐         ┌───────────────────────┐
│     PySpark Job       │         │    Kafka Consumer     │
│ (Structured Streaming)│         │     (Verification)    │
└──────────┬────────────┘         └───────────────────────┘
           │
           ▼
┌───────────────────────┐
│  Parquet Data Lake    │
│  (Partitioned Storage)│
└───────────────────────┘
```

1. **Order Generator**: Simulates real-time e-commerce orders using the Python `Faker` library, outputting structured JSON messages.
2. **Kafka Ingestion**: Exposes a Kafka cluster (via Docker Compose) containing the `orders` topic. A python-based Producer continuously streams transaction data to the broker.
3. **Stream Processing (PySpark)**: Reads records from Kafka, parses and validates schemas, derives new metrics (such as `total_amount`), standardizes timestamps, and filters out malformed transactions.
4. **Data Lake Storage**: Writes the processed records to a local Parquet data sink, partitioned dynamically by product `category`.

---

## Folder Structure

```
.
├── docker-compose.yml       # Docker environment for Kafka & Zookeeper
├── .env                     # App configuration and environment variables
├── .gitignore               # Ignored files for local dev and Spark artifacts
├── requirements.txt         # Python dependencies
├── README.md                # Detailed setup and instructions
│
├── config/
│   ├── __init__.py
│   └── settings.py          # Environment settings loader
│
└── src/
    ├── __init__.py
    ├── producer/
    │   ├── __init__.py
    │   ├── generator.py     # Generates mock data using Faker
    │   └── producer.py      # Connects to Kafka and sends order records
    ├── consumer/
    │   ├── __init__.py
    │   └── consumer.py      # Console consumer to verify message delivery
    └── streaming/
        ├── __init__.py
        └── spark_processor.py # PySpark Structured Streaming application
```

---

## Prerequisites

Before running this platform, make sure you have installed:

1. **Docker Desktop**: Required to spin up the Kafka and Zookeeper broker containers.
2. **Python 3.8+**: To run the Python producer, consumer, and PySpark logic.
3. **Java 8 or 11 JRE/JDK**: **Required by PySpark**.
   - Make sure your `JAVA_HOME` environment variable is pointing to your Java installation.
   - Run `java -version` to verify Java is available in your shell.

---

## Step-by-Step Setup Guide

### Step 1: Start Kafka & Zookeeper
In your terminal, navigate to the project directory and run the following command to start the containers in the background:
```bash
docker compose up -d
```
Verify the services are running:
```bash
docker compose ps
```

### Step 2: Install Python Dependencies
Set up a Python virtual environment (optional but recommended) and install the packages listed in `requirements.txt`:
```bash
# Create virtual environment
python -m venv venv

# Activate on Windows (PowerShell)
.\venv\Scripts\Activate.ps1

# Install requirements
pip install -r requirements.txt
```

### Step 3: Run the Order Producer
Start the producer application. This script will continuously generate mock order records and publish them to Kafka.
```bash
python -m src.producer.producer
```
*(Keep this terminal running. It will log every 50 orders sent.)*

### Step 4: Verify Stream Ingestion (Optional)
In a **new terminal**, activate your virtual environment and run the verification consumer to print raw incoming messages:
```bash
python -m src.consumer.consumer
```
You should see real-time output showing orders as they land on the topic.

### Step 5: Start PySpark Structured Streaming Processor
In another **new terminal**, activate your virtual environment and run the Spark streaming application:
```bash
python -m src.streaming.spark_processor
```
- The application will automatically download the correct maven coordinate for the `spark-sql-kafka` connector based on your installed `pyspark` version.
- Once running, Spark will print incoming records to the console and write the processed output to the `data/parquet` folder.

---

## Data Schema & Outputs

### Input Message Format (JSON)
```json
{
  "order_id": "416b23b8-7cfa-40ea-ad6f-124b1ffdfa6f",
  "user_id": "USR_8302",
  "product_id": "PRD_412",
  "product_name": "Smartwatch",
  "category": "Electronics",
  "price": 142.15,
  "quantity": 1,
  "timestamp": "2026-06-02T15:06:09.123456Z",
  "payment_method": "Credit Card",
  "shipping_city": "New York",
  "shipping_state": "NY"
}
```

### Cleaned and Transformed Schema
The PySpark job refines the data schema:
- Converts the string `timestamp` to `order_timestamp` (TimestampType).
- Adds a calculated column `total_amount` (`price * quantity`).
- Adds a processing metadata field `processed_timestamp` (TimestampType).
- Outputs to `data/parquet` partitioned by `category`.

### Parquet Output Structure
Data is stored inside `data/parquet/` organized by category folders:
```
data/parquet/
├── category=Electronics/
│   └── part-00000-xxxx.snappy.parquet
├── category=Apparel/
│   └── part-00000-xxxx.snappy.parquet
└── ...
```
Checkpoints for fault tolerance are maintained under `data/checkpoints/`.
