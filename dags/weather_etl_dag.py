from datetime import datetime
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup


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
    with TaskGroup("extract_group"):

        @task
        def extract_city_1():
            return "raw-data-city-1"

        @task
        def extract_city_2():
            return "raw-data-city-2"

        @task
        def extract_city_3():
            return "raw-data-city-3"

        city1 = extract_city_1()
        city2 = extract_city_2()
        city3 = extract_city_3()

    # ----------------------
    # TRANSFORM GROUP
    # ----------------------
    with TaskGroup("transform_group"):

        @task
        def transform_city(data):
            return f"transformed-{data}"

        t1 = transform_city(city1)
        t2 = transform_city(city2)
        t3 = transform_city(city3)

    # ----------------------
    # LOAD GROUP
    # ----------------------
    with TaskGroup("load_group"):

        @task
        def load_to_db(data):
            print(f"Loading into DB: {data}")

        l1 = load_to_db(t1)
        l2 = load_to_db(t2)
        l3 = load_to_db(t3)

    # ----------------------
    # NOTIFY
    # ----------------------
    @task
    def notify():
        print("Weather ETL pipeline completed successfully.")

    notify() << [l1, l2, l3]


weather_etl()
