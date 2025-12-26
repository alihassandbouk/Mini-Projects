from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def extract_weather_data():
    # Simulate data extraction
    status = {"status": "success"}
    return status

def transform_weather(**context):
    state = context['ti'].xcom_pull(task_ids='extract_weather_data')
    return state

def load_weather(**context):
    state = context['ti'].xcom_pull(task_ids='transform_weather')
    print(state)



default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1
}

with DAG('open_meteo_etl', default_args=default_args, schedule_interval='@minute', catchup=False) as dag:
    extract_task = PythonOperator(
        task_id='extract_weather_data',
        python_callable=extract_weather_data
    )

    transform_task = PythonOperator(
        task_id='transform_weather',
        python_callable=transform_weather
    )

    load_task = PythonOperator(
        task_id='load_weather',
        python_callable=load_weather
    )

    extract_task >> transform_task >> load_task