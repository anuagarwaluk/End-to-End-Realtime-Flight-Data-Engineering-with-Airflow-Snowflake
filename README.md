# End-to-End-Realtime-Flight-Data-Engineering-with-Airflow-Snowflake
This project implements an end-to-end flight data engineering pipeline using Apache Airflow for orchestration and Snowflake as the data warehouse, following a medallion architecture pattern with bronze, silver, and gold data layers.  Built with Python scripts for each layer and Docker Compose for containerized deployment with real-time analytics.

# Flight Operations Analytics Pipeline with Airflow and Snowflake

An end-to-end data engineering project that ingests live flight data from the OpenSky Network API, processes it through a Bronze, Silver and Gold medallion architecture using Apache Airflow, and loads the final aggregates into Snowflake for analytics and dashboarding.

Built as part of the [Krish Naik Academy data engineering project](https://www.krishnaik.in/project/nkdn).

## Architecture

![Architecture diagram](assets/architecture.png)

```
OpenSky API ──> Bronze (raw JSON) ──> Silver (clean CSV) ──> Gold (aggregates) ──> Snowflake
                        │                    │                     │                   │
                        └────────────── Airflow DAG (runs every 30 minutes) ──────────┘
```

The pipeline follows the medallion pattern:

| Layer | Script | What it does |
|-------|--------|--------------|
| Bronze | `scripts/bronze_layer.py` | Calls the OpenSky `states/all` API and saves the raw JSON response to `/opt/airflow/data/bronze/` with a timestamped filename |
| Silver | `scripts/silver_layer.py` | Parses the raw JSON into a pandas DataFrame, applies column names, and keeps the fields needed for analysis (`icao24`, `origin_country`, `velocity`, `on_ground`) as a CSV |
| Gold | `scripts/gold_layer.py` | Aggregates by `origin_country` to produce total flights, average velocity and grounded flight counts |
| Load | `scripts/snowflake_implement.py` | Merges the Gold aggregates into `FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE` using an idempotent `MERGE` keyed on window start and country |

Each task passes its output file path to the next task through Airflow XComs.

## Tech Stack

- **Apache Airflow 2.9.3** for orchestration and scheduling
- **Snowflake** as the cloud data warehouse
- **PostgreSQL 15** as the Airflow metadata database
- **Docker Compose** for local deployment
- **Python** with pandas, requests and the Snowflake connector

## Project Structure

```
.
├── assets/
│   ├── architecture.png          # Architecture diagram
│   └── architecture.svg          # Editable vector version
├── dags/
│   └── flight-pipeline.py        # DAG: flights_ops_medallion_pipe
├── scripts/
│   ├── bronze_layer.py           # Raw ingestion from OpenSky API
│   ├── silver_layer.py           # Cleaning and column selection
│   ├── gold_layer.py             # Aggregation by country
│   └── snowflake_implement.py    # MERGE load into Snowflake
├── docker-compose.yml            # Postgres + Airflow init, webserver, scheduler
├── DOCUMENTATION.md              # Env vars, SQL setup and dashboard queries
└── .gitignore
```

## Prerequisites

- Docker and Docker Compose
- A Snowflake account with permission to create a database, schema and table
- Internet access for the OpenSky Network API (no API key needed for the public endpoint)

## Setup

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd AIRFLOW-SNOWFLAKE-PROJECT
```

### 2. Create a `.env` file

Docker Compose reads these variables. Set your own values:

```env
# Postgres (Airflow metadata DB)
POSTGRES_USER=your_user
POSTGRES_PASSWORD=your_password
POSTGRES_DB=flightsdb

# Airflow admin account
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_FIRSTNAME=Your
AIRFLOW_ADMIN_LASTNAME=Name
AIRFLOW_ADMIN_EMAIL=admin@example.com
AIRFLOW_ADMIN_PASSWORD=your_password
```

### 3. Create the Snowflake objects

Run this in a Snowflake worksheet:

```sql
CREATE DATABASE IF NOT EXISTS FLIGHTS;
CREATE SCHEMA IF NOT EXISTS FLIGHTS_SCHEMA;

USE SCHEMA FLIGHTS_SCHEMA;

CREATE TABLE FLIGHT_TABLE (
    window_start TIMESTAMP,
    origin_country TEXT,
    total_flights INT,
    avg_velocity FLOAT,
    on_ground INT,
    load_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (window_start, origin_country)
);
```

### 4. Start the stack

```bash
docker compose up -d
```

This brings up Postgres, initialises the Airflow database, creates the admin user, and starts the webserver and scheduler. The Airflow UI is available at `http://localhost:8080`.

### 5. Add the Snowflake connection in Airflow

In the Airflow UI go to Admin, then Connections, and create a connection with:

- **Connection Id:** `flight_snowflake`
- **Login:** your Snowflake username
- **Password:** your Snowflake password
- **Extra:**

```json
{
  "account": "your_account_identifier",
  "warehouse": "your_warehouse",
  "role": "your_role"
}
```

### 6. Run the pipeline

Enable the `flights_ops_medallion_pipe` DAG in the UI. It is scheduled to run every 30 minutes (`*/30 * * * *`) and can also be triggered manually. Task order:

```
bronze_ingest >> silver_transform >> gold_layer >> snowflake_load
```

## Snowflake Dashboard Queries

Sample queries for building a dashboard on top of `FLIGHT_TABLE`:

**Top 5 countries by total flights**
```sql
SELECT origin_country, SUM(total_flights) AS total_flights
FROM FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE
GROUP BY origin_country
ORDER BY total_flights DESC
LIMIT 5;
```

**Countries with the fastest average flights**
```sql
SELECT origin_country, ROUND(AVG(avg_velocity), 2) AS avg_speed
FROM FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE
GROUP BY origin_country
ORDER BY avg_speed DESC
LIMIT 5;
```

**Total flights**
```sql
SELECT SUM(total_flights) AS total_flights
FROM FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE;
```

**Active countries**
```sql
SELECT COUNT(DISTINCT origin_country) AS countries
FROM FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE;
```

**Flight activity trend over time**
```sql
SELECT DATE(window_start) AS flight_date, SUM(total_flights) AS total_flights
FROM FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE
GROUP BY DATE(window_start)
ORDER BY flight_date;
```

## Data Source

- API endpoint: `https://opensky-network.org/api/states/all`
- API documentation: https://openskynetwork.github.io/opensky-api/rest.html

## Acknowledgements

Project built while following the flight operations analytics course on [Krish Naik Academy](https://www.krishnaik.in/project/nkdn), taught by Sudhanshu.

