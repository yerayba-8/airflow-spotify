from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd

# ── Funciones que ejecutará cada tarea ────────────────────────────────

def extraer_datos():
    """Simula la extracción de datos de una fuente"""
    datos = {
        'artista': ['Bad Bunny', 'Taylor Swift', 'Drake', 'The Weeknd', 'Bizarrap'],
        'popularidad': [95, 98, 91, 93, 87],
        'genero': ['latin', 'pop', 'hip-hop', 'r&b', 'latin']
    }
    df = pd.DataFrame(datos)
    print(f"✅ Datos extraídos: {len(df)} artistas")
    print(df.to_string(index=False))
    return datos

def transformar_datos(**context):
    """Filtra artistas con popularidad mayor a 90"""
    datos = context['ti'].xcom_pull(task_ids='extraer')
    df = pd.DataFrame(datos)
    df_filtrado = df[df['popularidad'] > 90]
    print(f"✅ Datos transformados: {len(df_filtrado)} artistas con popularidad > 90")
    print(df_filtrado.to_string(index=False))
    return df_filtrado.to_dict()

def cargar_datos(**context):
    """Simula la carga de datos a un destino"""
    datos = context['ti'].xcom_pull(task_ids='transformar')
    df = pd.DataFrame(datos)
    print(f"✅ Datos cargados: {len(df)} registros escritos")
    print("\n🎵 Resumen final:")
    print(f"   Artistas procesados: {len(df)}")
    print(f"   Popularidad media:   {df['popularidad'].mean():.1f}")
    print(f"   Géneros únicos:      {df['genero'].nunique()}")

# ── Definición del DAG ─────────────────────────────────────────────────

with DAG(
    dag_id='01_primer_dag',
    description='Pipeline ETL básico con artistas de Spotify',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['spotify', 'etl', 'ejemplo']
) as dag:

    extraer = PythonOperator(
        task_id='extraer',
        python_callable=extraer_datos
    )

    transformar = PythonOperator(
        task_id='transformar',
        python_callable=transformar_datos
    )

    cargar = PythonOperator(
        task_id='cargar',
        python_callable=cargar_datos
    )

    # Definir el orden de ejecución
    extraer >> transformar >> cargar