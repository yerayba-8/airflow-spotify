from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import json
import os

# ── Rutas ──────────────────────────────────────────────────────────────
DATA_PATH   = '/opt/airflow/data/spotify.csv'
OUTPUT_PATH = '/opt/airflow/data/reporte_spotify.json'

# ── Tareas ─────────────────────────────────────────────────────────────

def extraer(**context):
    """Lee el CSV y valida que los datos son correctos"""
    df = pd.read_csv(DATA_PATH)
    
    print(f"✅ Dataset cargado: {df.shape[0]:,} canciones, {df.shape[1]} columnas")
    print(f"   Columnas: {list(df.columns)}")
    print(f"   Nulos: {df.isnull().sum().sum()}")
    
    # Pasar solo metadatos por XCom (no el DataFrame entero)
    return {
        'filas':    int(df.shape[0]),
        'columnas': int(df.shape[1]),
        'nulos':    int(df.isnull().sum().sum())
    }

def limpiar(**context):
    """Limpia el dataset: duplicados, nulos y canciones sin popularidad"""
    df = pd.read_csv(DATA_PATH)
    filas_original = len(df)
    
    df = df.drop_duplicates()
    df = df.dropna()
    df = df[df['popularity'] > 0]
    df['track_genre'] = df['track_genre'].str.strip().str.lower()
    df['explicit']    = df['explicit'].astype(int)
    
    filas_final = len(df)
    eliminadas  = filas_original - filas_final
    
    print(f"✅ Limpieza completada:")
    print(f"   Filas originales:  {filas_original:,}")
    print(f"   Filas eliminadas:  {eliminadas:,}")
    print(f"   Filas resultantes: {filas_final:,}")
    
    return {
        'filas_original': filas_original,
        'filas_final':    filas_final,
        'eliminadas':     eliminadas
    }

def analizar(**context):
    """Genera los insights principales del dataset"""
    df = pd.read_csv(DATA_PATH)
    df = df.drop_duplicates().dropna()
    df = df[df['popularity'] > 0]
    df['track_genre'] = df['track_genre'].str.strip().str.lower()

    # Top 10 artistas
    top_artistas = (
        df.groupby('artists')['popularity']
        .mean()
        .sort_values(ascending=False)
        .head(10)
        .round(1)
        .to_dict()
    )

    # Top 10 géneros
    top_generos = (
        df.groupby('track_genre')['popularity']
        .mean()
        .sort_values(ascending=False)
        .head(10)
        .round(1)
        .to_dict()
    )

    # Feature más correlacionada con popularidad
    audio_features = [
        'danceability', 'energy', 'loudness', 'speechiness',
        'acousticness', 'instrumentalness', 'liveness', 'valence', 'tempo'
    ]
    correlaciones = (
        df[audio_features + ['popularity']]
        .corr()['popularity']
        .drop('popularity')
        .abs()
        .sort_values(ascending=False)
        .round(4)
        .to_dict()
    )

    insights = {
        'total_canciones':      int(len(df)),
        'total_artistas':       int(df['artists'].nunique()),
        'total_generos':        int(df['track_genre'].nunique()),
        'popularidad_media':    round(float(df['popularity'].mean()), 1),
        'top_artistas':         top_artistas,
        'top_generos':          top_generos,
        'correlaciones':        correlaciones,
        'feature_mas_relevante': list(correlaciones.keys())[0]
    }

    print(f"✅ Análisis completado:")
    print(f"   Canciones analizadas: {insights['total_canciones']:,}")
    print(f"   Artistas únicos:      {insights['total_artistas']:,}")
    print(f"   Géneros únicos:       {insights['total_generos']}")
    print(f"   Popularidad media:    {insights['popularidad_media']}")
    print(f"\n🎵 Top 5 artistas:")
    for artista, pop in list(top_artistas.items())[:5]:
        print(f"   {artista:<20} {pop}")
    print(f"\n🎸 Top 5 géneros:")
    for genero, pop in list(top_generos.items())[:5]:
        print(f"   {genero:<20} {pop}")
    print(f"\n📊 Feature más correlacionada: {insights['feature_mas_relevante']}")

    return insights

def guardar_reporte(**context):
    """Guarda el reporte final en JSON"""
    insights = context['ti'].xcom_pull(task_ids='analizar')
    meta_limpieza = context['ti'].xcom_pull(task_ids='limpiar')

    reporte = {
        'fecha_generacion': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'pipeline':         '02_spotify_pipeline',
        'limpieza':         meta_limpieza,
        'analisis':         insights
    }

    with open(OUTPUT_PATH, 'w', encoding='utf-8') as f:
        json.dump(reporte, f, ensure_ascii=False, indent=2)

    print(f"✅ Reporte guardado en: {OUTPUT_PATH}")
    print(f"   Tamaño: {os.path.getsize(OUTPUT_PATH):,} bytes")
    print(f"\n📋 Resumen ejecutivo:")
    print(f"   Canciones procesadas: {insights['total_canciones']:,}")
    print(f"   Artistas únicos:      {insights['total_artistas']:,}")
    print(f"   Popularidad media:    {insights['popularidad_media']}/100")
    print(f"   Feature clave:        {insights['feature_mas_relevante']}")

# ── Definición del DAG ──────────────────────────────────────────────────

with DAG(
    dag_id='02_spotify_pipeline',
    description='Pipeline ETL completo sobre dataset real de Spotify (114k canciones)',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['spotify', 'etl', 'produccion']
) as dag:

    t_extraer  = PythonOperator(task_id='extraer',  python_callable=extraer)
    t_limpiar  = PythonOperator(task_id='limpiar',  python_callable=limpiar)
    t_analizar = PythonOperator(task_id='analizar', python_callable=analizar)
    t_guardar  = PythonOperator(task_id='guardar',  python_callable=guardar_reporte)

    t_extraer >> t_limpiar >> t_analizar >> t_guardar