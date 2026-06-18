from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from datetime import datetime
import pandas as pd
import os

DATA_PATH   = '/opt/airflow/data/spotify.csv'
SIGNAL_PATH = '/opt/airflow/data/nuevo_dataset.csv'

def procesar_archivo(**context):
    """Se ejecuta solo cuando el sensor detecta el archivo"""
    df = pd.read_csv(SIGNAL_PATH)
    print(f"✅ Archivo detectado y procesado: {len(df):,} filas")
    print(df.head())

def reporte_final(**context):
    print("✅ Pipeline completado tras detectar nuevo archivo")
    print(f"   Fecha: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

with DAG(
    dag_id='03_sensores',
    description='Ejemplo de FileSensor esperando un archivo',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['airflow', 'sensores']
) as dag:

    esperar_archivo = FileSensor(
        task_id='esperar_archivo',
        filepath=SIGNAL_PATH,
        poke_interval=10,   # Comprueba cada 10 segundos
        timeout=120,        # Falla si no aparece en 2 minutos
        mode='poke'
    )

    procesar = PythonOperator(
        task_id='procesar',
        python_callable=procesar_archivo
    )

    reporte = PythonOperator(
        task_id='reporte',
        python_callable=reporte_final
    )

    esperar_archivo >> procesar >> reporte