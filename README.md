[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/zxrjpSQn)
# ETL-Pipeline-for-Weather-Data-Using-Airflow

```markdown
# 📘 **ETL Pipeline for Weather Data Using Airflow**

This project implements a complete **ETL (Extract–Transform–Load)** pipeline using **Apache Airflow**, based on the assignment requirements for the MLOps course.

The pipeline fetches hourly weather data from the **Open-Meteo API**, transforms it, loads it into a **PostgreSQL** database, performs **data quality checks**, and finally sends a **completion notification**.

---

## 🚀 **1. Project Overview**

This ETL pipeline:

✔ Uses **Airflow TaskFlow API**  
✔ Organizes work using **TaskGroups** (extract / transform / load / notify)  
✔ Includes **retries** and **error handling** for API calls  
✔ Computes **weather statistics** (min/max/avg)  
✔ Stores processed data into **PostgreSQL**  
✔ Performs **data quality checks** (null checks, value ranges)  
✔ Ends with a simulated **team notification**

---

## 📂 **2. Project Structure**

```
.
├── dags/
│   └── weather_etl_dag.py        # Main ETL DAG
├── docker-compose.yaml           # Airflow + Postgres services
├── logs/                         # Airflow logs
├── plugins/                      # Custom plugins (empty)
└── README.md                     # This documentation
```

---

## 🏗 **3. Airflow DAG Architecture**

### The pipeline uses four TaskGroups:

1. **extract_group**
   * Extracts hourly temperature data for 3 cities (Islamabad, Lahore, Karachi).
   * Uses retries + exponential backoff.

2. **transform_group**
   * Converts Celsius → Fahrenheit
   * Adds processing timestamp
   * Computes min/max/avg temperature

3. **load_group**
   * Loads rows into PostgreSQL (`weather_data` table)
   * Performs strong data quality checks
   * Validates temperature ranges and null values

4. **notify**
   * Prints a success message upon completion
   * Simulates sending a notification to the team

---

## 🌐 **4. Extract Step (Open-Meteo API)**

* Uses `requests.get()` with timeout
* Implements:
  * **3 retries**
  * **exponential backoff**
  * **error handling (`try/except`)**

Each extraction task returns raw API JSON and the city name.

---

## 🔧 **5. Transform Step**

For each city:

✔ Convert Celsius → Fahrenheit  
✔ Add `timestamp_utc`  
✔ Calculate:
* `min_f`
* `max_f`
* `avg_f`

✔ Structure all processed data into a dictionary passed to the load phase.

---

## 🗂 **6. Load Step (PostgreSQL)**

Connects using a Postgres Airflow connection:

```
Conn Id: weather_postgres
Host:    weather-db
DB:      weather_db
Port:    5432
User:    weather_user
Pass:    weather_pass
```

### The table:

```sql
CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(50),
    timestamp_utc TIMESTAMP,
    min_temp_f FLOAT,
    max_temp_f FLOAT,
    avg_temp_f FLOAT
);
```

### Data quality checks include:

* Null checks for min/max/avg
* Value range checks (−100°F to 150°F)
* Raise `ValueError` if invalid → Airflow marks task as failed

If all checks pass → the row is inserted.

---

## 🔔 **7. Notification Step**

Final step:

```python
print("Weather ETL pipeline completed successfully for: ...")
```

This simulates sending a Slack/email/SMS notification.

---

## 🐳 **8. Running the Project (Commands)**

### **Step 1 — Start Airflow & PostgreSQL**

From the project directory:

```bash
docker compose up
```

To run containers in background:

```bash
docker compose up -d
```

To stop:

```bash
docker compose down
```

---

### **Step 2 — Initialize Airflow (first time only)**

```bash
docker compose up airflow-init
```

---

### **Step 3 — Open Airflow UI**

Open your browser:

```
http://localhost:8080
```

Login:

* **Username:** airflow
* **Password:** airflow

---

### **Step 4 — Add Airflow Connection**

Airflow UI → **Admin → Connections → + Add**

| Field     | Value              |
| --------- | ------------------ |
| Conn Id   | `weather_postgres` |
| Conn Type | `Postgres`         |
| Host      | `weather-db`       |
| Schema    | `weather_db`       |
| Login     | `weather_user`     |
| Password  | `weather_pass`     |
| Port      | `5432`             |

---

### **Step 5 — Create Table in PostgreSQL**

```bash
docker exec -it etl-pipeline-for-weather-data-using-airflow-mmasabalvi-weather-db-1 \
  psql -U weather_user -d weather_db
```

Inside psql:

```sql
CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(50),
    timestamp_utc TIMESTAMP,
    min_temp_f FLOAT,
    max_temp_f FLOAT,
    avg_temp_f FLOAT
);
```

Exit:

```sql
\q
```

---

### **Step 6 — Trigger DAG**

In Airflow UI:

* Click **weather_etl_pipeline**
* Trigger DAG manually
* View progress in **Graph View**

---

## 🧪 **9. Verifying Inserts**

Check inserted rows:

```bash
docker exec -it etl-pipeline-for-weather-data-using-airflow-mmasabalvi-weather-db-1 psql -U weather_user -d weather_db -c "SELECT * FROM weather_data;"
```

You should see rows for:

* Islamabad
* Lahore
* Karachi

---

## 🎯 **10. Submission Summary**

Your pipeline now satisfies **all assignment goals**:

✔ Airflow DAG with TaskFlow API  
✔ Organized TaskGroups  
✔ Error handling + retries  
✔ Data quality checks  
✔ Completion notification

---
```

Just copy everything above (including the triple backticks at the start and end) and paste it into your `README.md` file. It's ready to go! 🚀