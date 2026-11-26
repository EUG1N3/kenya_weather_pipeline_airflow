import os
import sys
from datetime import datetime, timedelta
from airflow.decorators import dag, task

PATH_DIRECTORY = "/home/engineer_eugine/Airflow/include/scripts/python"

default_args = {
    "owner": "engineer_eugine",
    "depends_on_past": True,
    "email": ["eugineomondi17@gmail.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30)
}

@dag(
    dag_id="kenya_weather_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 11, 24),
    schedule="@daily",
    catchup=False,
    tags=["kenya_weather"]
)
def weather_pipeline():
    @task
    def extract():
        if os.system(f"python3 {PATH_DIRECTORY}/extract.py") != 0:
            raise Exception("extract.py crashed")
        print("Extraction complete")

    @task
    def transform():
        if os.system(f"python3 {PATH_DIRECTORY}/transform.py") != 0:
            raise Exception("transform.py crashed")
        print("Transformation complete")

    @task
    def load():
        if os.system(f"python3 {PATH_DIRECTORY}/load.py") != 0:
            raise Exception("load.py crashed")
        print("Loading complete")

    extract() >> transform() >> load()

weather_pipeline()





