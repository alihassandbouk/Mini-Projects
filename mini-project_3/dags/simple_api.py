from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import psycopg2
import os

def classify_weather(code):
    if code == 0:
        return "Clear"
    elif code in [1, 2, 3]:
        return "Cloudy"
    elif code in [45, 48]:
        return "Fog"
    elif code in [51, 53, 55]:
        return "Drizzle"
    else:
        return "Other"

def extract_weather_data():
    data  = requests.get("https://api.open-meteo.com/v1/forecast?latitude=33.8938&longitude=35.5018&current_weather=true")

    
    return {
        "temperature": data.json().get("current_weather").get("temperature"),
        "windspeed": data.json().get("current_weather").get("windspeed"),
        "weathercode": data.json().get("current_weather").get("weathercode"),
        "time": data.json().get("current_weather").get("time")
    }

def transform_weather(**context):
    data = context['ti'].xcom_pull(task_ids='extract_weather_data')
    return {
        "temperature_c": data['temperature'],
        "temperature_f": data['temperature'] * 9/5 + 32,
        "windspeed_mps": data['windspeed']/3.6,
        "weathercode": (data['weathercode'], classify_weather(data['weathercode'])),
        "time": data['time']
    }

def load_weather(**context):
    data = context['ti'].xcom_pull(task_ids='transform_weather')
    dbname = os.environ.get("POSTGRES_DB")
    user = os.environ.get("POSTGRES_USER")
    password = os.environ.get("POSTGRES_PASSWORD")

    try:
        if not dbname or not user or not password:
            raise ValueError("Environment variables POSTGRES_DB, POSTGRES_USER, and POSTGRES_PASSWORD must be set.")
    except ValueError as ve:
        print(ve)
        return "Failed to load data due to missing environment variables."
    
    try:
        float(data['temperature_c'])
        float(data['temperature_f'])
        float(data['windspeed_mps'])
    except ValueError:
        print("Data type conversion error.")
        return "Failed to load data due to data type conversion error."

    try:
        conn = psycopg2.connect(
            dbname=dbname,
            user=user,
            password=password,
            host="pg",
        port="5432"
    )
    except psycopg2.OperationalError as e:
        print(f"Database connection error: {e}")
        return "Failed to load data due to database connection error."
    
    try:
        conn = psycopg2.connect(
            dbname=dbname,
            user=user,
            password=password,
            host="pg",
        port="5432"
    )
    except psycopg2.OperationalError as e:
        print(f"Database connection error: {e}")
        return "Failed to load data due to database connection error."

    try:
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS weather_observations (
                id SERIAL PRIMARY KEY,
                temperature_c FLOAT,
            temperature_f FLOAT,
            windspeed_mps FLOAT,
            weather_category TEXT,
            observation_time TIMESTAMP
        );  
    """)
    except psycopg2.Error as e:
        print(f"Error creating table: {e}")
        cursor.close()
        conn.close()
        return "Failed to load data due to table creation error."


    cursor.execute("""
            INSERT INTO weather_observations (temperature_c, temperature_f, windspeed_mps, weather_category, observation_time)
            VALUES (%s, %s, %s, %s, %s);
        """, (
            data['temperature_c'],
            data['temperature_f'],
            data['windspeed_mps'],
            data['weathercode'][1],
            data['time']
        )   )
    conn.commit()
    cursor.close()
    conn.close()
    return "Data loaded successfully"




default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1
}

with DAG('open_meteo_etl', default_args=default_args, schedule_interval='0 * * * *', catchup=False) as dag:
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