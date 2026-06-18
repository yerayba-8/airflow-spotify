from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime
import pandas as pd

DATA_PATH = '/opt/airflow/data/spotify.csv'

def evaluar_volumen(**context):
    """Decide el camino según el volumen de datos"""
    df = pd.read_csv(DATA_PATH)
    df = df.drop_duplicates().dropna()
    df = df[df['popularity'] > 0]
    
    filas = len(df)
    print(f"📊 Filas detectadas: {filas:,}")
    
    if filas > 50000:
        print("➡️  Volumen alto: procesamiento pesado")
        return 'procesar_volumen_alto'
    else:
        print("➡️  Volumen bajo: procesamiento ligero")
        return 'procesar_volumen_bajo'

def procesar_volumen_alto(**context):
    df = pd.read_csv(DATA_PATH)
    df = df.drop_duplicates().dropna()
    df = df[df['popularity'] > 0]
    
    print(f"🔴 Procesamiento pesado: {len(df):,} filas")
    
    top = (
        df.groupby('track_genre')['popularity']
        .agg(['mean', 'count'])
        .sort_values('mean', ascending=False)
        .head(10)
        .round(1)
    )
    print("\nTop 10 géneros (análisis completo):")
    print(top.to_string())

def procesar_volumen_bajo(**context):
    df = pd.read_csv(DATA_PATH)
    print(f"🟢 Procesamiento ligero: {len(df):,} filas")
    print(f"   Popularidad media: {df['popularity'].mean():.1f}")

def reporte_final(**context):
    print("✅ Pipeline de branching completado")

with DAG(
    dag_id='04_branching',
    description='Pipeline con decisión de ruta según volumen de datos',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['airflow', 'branching']
) as dag:

    inicio = EmptyOperator(task_id='inicio')

    evaluar = BranchPythonOperator(
        task_id='evaluar_volumen',
        python_callable=evaluar_volumen
    )

    rama_alta = PythonOperator(
        task_id='procesar_volumen_alto',
        python_callable=procesar_volumen_alto
    )

    rama_baja = PythonOperator(
        task_id='procesar_volumen_bajo',
        python_callable=procesar_volumen_bajo
    )

    fin = EmptyOperator(
        task_id='fin',
        trigger_rule='none_failed_min_one_success'
    )

    inicio >> evaluar >> [rama_alta, rama_baja] >> fin