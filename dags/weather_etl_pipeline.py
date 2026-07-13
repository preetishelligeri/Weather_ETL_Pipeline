from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from datetime import datetime
import requests


def extract_weather():

    url = "https://api.open-meteo.com/v1/forecast?latitude=12.97&longitude=77.59&current=temperature_2m,relative_humidity_2m,wind_speed_10m"

    response = requests.get(url)

    data = response.json()

    weather = {
        "city": "Bangalore",
        "temperature": data["current"]["temperature_2m"],
        "humidity": data["current"]["relative_humidity_2m"],
        "wind_speed": data["current"]["wind_speed_10m"],
        "recorded_at": datetime.now()
    }

    return weather



def load_weather():

    weather = extract_weather()

    hook = PostgresHook(
        postgres_conn_id="weather_postgres"
    )


    query = """
    INSERT INTO weather_data
    (
        city,
        temperature,
        humidity,
        wind_speed,
        recorded_at
    )
    VALUES (%s,%s,%s,%s,%s)
    """


    hook.run(
        query,
        parameters=(
            weather["city"],
            weather["temperature"],
            weather["humidity"],
            weather["wind_speed"],
            weather["recorded_at"]
        )
    )



with DAG(
    dag_id="weather_etl_pipeline",
    start_date=datetime(2026,7,1),
    schedule="@hourly",
    catchup=False
) as dag:


    extract_task = PythonOperator(
        task_id="extract_weather",
        python_callable=extract_weather
    )


    load_task = PythonOperator(
        task_id="load_weather",
        python_callable=load_weather
    )


    extract_task >> load_task