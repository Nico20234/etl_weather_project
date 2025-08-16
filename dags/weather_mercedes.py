from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import random
import mysql.connector
import pandas as pd

# Configuración DAG
default_args = {
    'owner': 'nico',
    'retries': 1,
    'retry_delay': timedelta(minutes=1)
}

# Función: Generar datos simulados
def extract_weather_data():
    data = []
    for _ in range(5):  # 5 mediciones por ejecución
        record = {
            'timestamp': datetime.utcnow(),
            'temperature_c': round(random.uniform(10, 35), 2),
            'humidity': random.randint(30, 90),
            'wind_speed': round(random.uniform(0, 15), 2)
        }
        data.append(record)

    df = pd.DataFrame(data)
    df.to_csv('/tmp/weather_mercedes.csv', index=False)
    print("✅ Datos simulados guardados en /tmp/weather_mercedes.csv")
    
# Función: Cargar datos en MySQL
def load_to_mysql():
    df = pd.read_csv('/tmp/weather_mercedes.csv')

    conn = mysql.connector.connect(
        host="127.0.0.1",   # Cambiar si usas otra IP
        user="root",
        password="",        # Cambiar si tenés password
        database="climadb"
    )
    cursor = conn.cursor()
    for _, row in df.iterrows():
        cursor.execute("""
            INSERT INTO weather_mercedes (timestamp, temperature_c, humidity, wind_speed)
            VALUES (%s, %s, %s, %s)
        """, (row['timestamp'], row['temperature_c'], row['humidity'], row['wind_speed']))
    conn.commit()
    cursor.close()
    conn.close()
    print("✅ Datos cargados en MySQL")

# DAG
with DAG(
    dag_id='weather_mercedes',
    default_args=default_args,
    description='ETL simulando datos climáticos de Mercedes, Buenos Aires',
    schedule_interval='@daily',
    start_date=datetime(2025, 8, 15),
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id='extract_weather_data',
        python_callable=extract_weather_data
    )

    load_task = PythonOperator(
        task_id='load_to_mysql',
        python_callable=load_to_mysql
    )

    extract_task >> load_task

