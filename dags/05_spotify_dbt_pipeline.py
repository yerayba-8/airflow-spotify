from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import pandas as pd
import psycopg2

DATA_PATH = '/opt/airflow/data/spotify.csv'
DBT_PATH  = '/opt/airflow/dbt/spotify_dbt'

# ── Conexión a PostgreSQL ───────────────────────────────────────────────
def get_conn():
    return psycopg2.connect(
        host='postgres',
        database='airflow',
        user='airflow',
        password='airflow'
    )

# ── Tareas ──────────────────────────────────────────────────────────────

def cargar_datos_crudos(**context):
    """Carga el CSV de Spotify en PostgreSQL como tabla cruda"""
    df = pd.read_csv(DATA_PATH)
    df = df.drop_duplicates().dropna()
    df.columns = df.columns.str.lower().str.replace(' ', '_')

    conn   = get_conn()
    cursor = conn.cursor()

    cursor.execute("DROP TABLE IF EXISTS public.tracks CASCADE")
    cursor.execute("""
        CREATE TABLE public.tracks (
            idx               INTEGER,
            track_id          VARCHAR(100),
            artists           TEXT,
            album_name        TEXT,
            track_name        TEXT,
            popularity        INTEGER,
            duration_ms       INTEGER,
            explicit          BOOLEAN,
            danceability      FLOAT,
            energy            FLOAT,
            key               INTEGER,
            loudness          FLOAT,
            mode              INTEGER,
            speechiness       FLOAT,
            acousticness      FLOAT,
            instrumentalness  FLOAT,
            liveness          FLOAT,
            valence           FLOAT,
            tempo             FLOAT,
            time_signature    INTEGER,
            track_genre       VARCHAR(100)
        )
    """)

    rows = [tuple(row) for row in df.itertuples(index=False)]
    cursor.executemany("""
        INSERT INTO public.tracks VALUES (
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s
        )
    """, rows)

    conn.commit()
    cursor.close()
    conn.close()

    print(f"✅ {len(df):,} filas cargadas en public.tracks")

def verificar_resultados(**context):
    """Verifica las tablas generadas por dbt"""
    conn   = get_conn()
    cursor = conn.cursor()

    tablas = ['stg_tracks', 'top_genres', 'top_artists', 'audio_features_summary']

    print("📊 Resultados del pipeline dbt:\n")
    for tabla in tablas:
        try:
            cursor.execute(f"SELECT COUNT(*) FROM spotify.{tabla}")
            count = cursor.fetchone()[0]
            print(f"   spotify.{tabla:<30} {count:>8,} filas")
        except Exception as e:
            print(f"   spotify.{tabla:<30} ERROR: {e}")

    cursor.execute("""
        SELECT track_genre, popularidad_media
        FROM spotify.top_genres
        ORDER BY popularidad_media DESC
        LIMIT 5
    """)
    print("\n🎵 Top 5 géneros por popularidad:")
    for row in cursor.fetchall():
        print(f"   {row[0]:<20} {row[1]}")

    cursor.execute("""
        SELECT artists, popularidad_media
        FROM spotify.top_artists
        ORDER BY popularidad_media DESC
        LIMIT 5
    """)
    print("\n🎤 Top 5 artistas por popularidad:")
    for row in cursor.fetchall():
        print(f"   {row[0]:<25} {row[1]}")

    cursor.close()
    conn.close()

# ── DAG ─────────────────────────────────────────────────────────────────

with DAG(
    dag_id='05_spotify_dbt_pipeline',
    description='Pipeline completo: carga CSV → PostgreSQL → transformaciones dbt',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['spotify', 'dbt', 'produccion']
) as dag:

    t_cargar = PythonOperator(
        task_id='cargar_datos_crudos',
        python_callable=cargar_datos_crudos
    )

    t_dbt_run = BashOperator(
        task_id='dbt_run',
        bash_command=f'cd {DBT_PATH} && dbt run --profiles-dir {DBT_PATH}'
    )

    t_dbt_test = BashOperator(
        task_id='dbt_test',
        bash_command=f'cd {DBT_PATH} && dbt test --profiles-dir {DBT_PATH}'
    )

    t_verificar = PythonOperator(
        task_id='verificar_resultados',
        python_callable=verificar_resultados
    )

    t_cargar >> t_dbt_run >> t_dbt_test >> t_verificar