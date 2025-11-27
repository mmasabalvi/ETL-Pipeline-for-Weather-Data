from datetime import datetime, timedelta
import requests

from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup


CITIES = {
    "islamabad": {"lat": 33.6844, "lon": 73.0479},
    "lahore": {"lat": 31.5204, "lon": 74.3587},
    "karachi": {"lat": 24.8607, "lon": 67.0011},
}


@dag(
    dag_id="weather_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    description="ETL pipeline for fetching, transforming, and loading weather data.",
)
def weather_etl():

    # ----------------------
    # EXTRACT GROUP
    # ----------------------
    with TaskGroup("extract_group") as extract_group:

        @task(
            retries=3,
            retry_delay=timedelta(seconds=10),
            retry_exponential_backoff=True,
        )
        def extract_city(city_name: str, lat: float, lon: float):
            """
            Call Open-Meteo API for a single city.
            Returns raw JSON for that city.
            """
            base_url = "https://api.open-meteo.com/v1/forecast"
            params = {
                "latitude": lat,
                "longitude": lon,
                "hourly": "temperature_2m",
                "timezone": "auto",
            }

            try:
                resp = requests.get(base_url, params=params, timeout=10)
                resp.raise_for_status()
                data = resp.json()
            except Exception as e:
                # Any error will cause task failure and trigger Airflow retry
                raise RuntimeError(f"Failed to fetch data for {city_name}: {e}")

            # Return both city name and data (for downstream transforms)
            return {"city": city_name, "raw": data}

        # Create one task per city
        extracted = []
        for name, coords in CITIES.items():
            extracted.append(
                extract_city.override(task_id=f"extract_{name}")(
                    city_name=name, lat=coords["lat"], lon=coords["lon"]
                )
            )

    # ----------------------
    # TRANSFORM GROUP (placeholder for now)
    # ----------------------
    with TaskGroup("transform_group") as transform_group:

        @task
        def transform_city(payload: dict):
            """
            Convert temps C→F, add timestamp, compute daily stats.
            """
            city = payload["city"]
            raw = payload["raw"]

            temps_c = raw["hourly"]["temperature_2m"]
            timestamps = raw["hourly"]["time"]

            # Convert to Fahrenheit
            temps_f = [(c * 9/5) + 32 for c in temps_c]

            # Compute stats
            min_temp = min(temps_f)
            max_temp = max(temps_f)
            avg_temp = sum(temps_f) / len(temps_f)

            processed = {
                "city": city,
                "timestamp": datetime.utcnow().isoformat(),
                "hourly_f": temps_f,
                "min_f": min_temp,
                "max_f": max_temp,
                "avg_f": avg_temp,
            }

            return processed

        transformed = [transform_city(p) for p in extracted]


    # ----------------------
    # LOAD GROUP
    # ----------------------
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    with TaskGroup("load_group") as load_group:

        @task
        def load_to_db(payload: dict):
            """
            Inserts transformed data into PostgreSQL with quality checks.
            """
            city = payload["city"]
            timestamp = payload["timestamp"]
            min_f = payload["min_f"]
            max_f = payload["max_f"]
            avg_f = payload["avg_f"]

            # -----------------------
            # Data Quality Checks
            # -----------------------
            if min_f is None or max_f is None or avg_f is None:
                raise ValueError(f"Null temperature values for {city}")

            # Fahrenheit should be between -100F and +150F realistically
            if not (-100 <= min_f <= 150):
                raise ValueError(f"Unrealistic temp for {city} (min {min_f})")
            if not (-100 <= max_f <= 150):
                raise ValueError(f"Unrealistic temp for {city} (max {max_f})")

            # Connect to PostgreSQL
            hook = PostgresHook(postgres_conn_id="weather_postgres")
            conn = hook.get_conn()
            cursor = conn.cursor()

            insert_query = """
                INSERT INTO weather_data (city, timestamp_utc, min_temp_f, max_temp_f, avg_temp_f)
                VALUES (%s, %s, %s, %s, %s)
            """

            cursor.execute(insert_query, (city, timestamp, min_f, max_f, avg_f))
            conn.commit()
            cursor.close()

            return f"Inserted weather row for {city}"

        loaded = [load_to_db(p) for p in transformed]


    # ----------------------
    # NOTIFY
    # ----------------------
    @task
    def notify(cities: list[str]):
        print(f"Weather ETL pipeline completed successfully for: {', '.join(cities)}")

    notify(loaded)


weather_etl()
