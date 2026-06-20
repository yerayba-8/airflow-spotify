# 🎧 Airflow + dbt Spotify Pipeline

Pipeline de datos en producción que orquesta la ingesta, transformación y validación de **97.980 canciones reales de Spotify** usando Apache Airflow, dbt y PostgreSQL, todo desplegado con Docker.

Este proyecto es la continuación natural de [spotify-wrapped-analysis](https://github.com/yerayba-8/spotify-wrapped-analysis), donde se hizo el análisis exploratorio y el modelo de Machine Learning. Aquí el foco es **Data Engineering**: cómo mover, transformar y validar esos mismos datos de forma automatizada y reproducible.

---

## 🎯 Objetivo

Construir un pipeline ETL completo y orquestado que:

1. Cargue datos crudos de Spotify en una base de datos relacional
2. Transforme esos datos en tablas analíticas listas para consumo (con dbt)
3. Valide automáticamente la calidad de los datos en cada ejecución
4. Se ejecute de forma programada sin intervención manual

---

## 🏗️ Arquitectura

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐     ┌──────────────┐
│  CSV crudo  │ ──▶ │  PostgreSQL  │ ──▶ │     dbt      │ ──▶ │  Tablas      │
│  (114k filas)│     │  (raw data)  │     │ (staging +   │     │  analíticas  │
└─────────────┘     └──────────────┘     │   marts)     │     └──────────────┘
                                          └─────────────┘
        Todo orquestado y programado por Apache Airflow
```

**Servicios Docker:** webserver, scheduler, worker, triggerer, postgres, redis — 6 contenedores coordinados con un único `docker-compose.yaml`.

---

## 🛠️ Stack técnico

| Capa | Tecnología |
|---|---|
| Orquestación | Apache Airflow 2.9.1 |
| Transformación | dbt-core 1.8.0 + dbt-postgres |
| Base de datos | PostgreSQL 15 |
| Contenerización | Docker + Docker Compose |
| Lenguaje | Python 3.12, SQL |
| Lenguaje de pipelines | PythonOperator, BashOperator, FileSensor, BranchPythonOperator |

---

## 📁 Estructura del proyecto

```
airflow-spotify/
├── dags/
│   ├── 01_primer_dag.py              → DAG introductorio (ETL simulado + XCom)
│   ├── 02_spotify_pipeline.py        → ETL real sobre el CSV de Spotify
│   ├── 03_sensores.py                → FileSensor esperando archivos externos
│   ├── 04_branching.py               → Decisión de ruta según volumen de datos
│   └── 05_spotify_dbt_pipeline.py    → Pipeline final: carga + dbt run + dbt test
├── dbt/
│   └── spotify_dbt/
│       ├── models/
│       │   ├── staging/
│       │   │   ├── stg_tracks.sql           → Limpieza y deduplicación
│       │   │   └── schema.yml               → Tests de calidad de datos
│       │   └── marts/
│       │       ├── top_artists.sql
│       │       ├── top_genres.sql
│       │       └── audio_features_summary.sql
│       ├── dbt_project.yml
│       └── profiles.yml
├── data/
│   ├── spotify.csv
│   └── reporte_spotify.json
├── Dockerfile
├── docker-compose.yaml
└── .env
```

---

## 🔄 Pipeline principal: `05_spotify_dbt_pipeline`

El DAG más completo del proyecto, con 4 tareas encadenadas:

```
cargar_datos_crudos  →  dbt_run  →  dbt_test  →  verificar_resultados
```

1. **`cargar_datos_crudos`** — lee el CSV con Pandas, limpia duplicados y nulos, e inserta los datos en una tabla PostgreSQL
2. **`dbt_run`** — ejecuta las transformaciones SQL: un modelo staging (limpieza) y tres modelos mart (tablas analíticas finales)
3. **`dbt_test`** — valida automáticamente la calidad de los datos (unicidad, valores nulos)
4. **`verificar_resultados`** — consulta las tablas finales y genera un resumen ejecutivo en los logs

---

## 🔍 Hallazgo de calidad de datos

Durante el desarrollo, el test `unique` de dbt detectó un problema real en el dataset:

> **12.865 `track_id` duplicados** en los datos crudos — la misma canción aparecía repetida varias veces con metadatos ligeramente distintos.

**Solución aplicada:** deduplicación en el modelo `stg_tracks.sql` usando una window function, conservando la versión de mayor popularidad de cada canción:

```sql
ROW_NUMBER() OVER (
    PARTITION BY track_id 
    ORDER BY popularity DESC
) AS rn
```

Este es exactamente el tipo de problema que los tests de dbt están diseñados para detectar antes de que contamine los análisis posteriores.

---

## 📊 Resultados del análisis

Tras la limpieza, el pipeline procesó **97.980 canciones** (de las 114.000 originales, se eliminaron 16.020 filas con duplicados, nulos o popularidad 0).

**Estadísticas generales:**

| Métrica | Valor |
|---|---|
| Canciones procesadas | 97.980 |
| Artistas únicos | 29.826 |
| Géneros únicos | 114 |
| Popularidad media | 38.7 / 100 |

**Top 5 artistas por popularidad media:**

| Artista | Popularidad |
|---|---|
| Sam Smith; Kim Petras | 100.0 |
| Bizarrap; Quevedo | 99.0 |
| Manuel Turizo | 98.0 |
| Bad Bunny; Chencho Corleone | 97.0 |
| Bad Bunny; Bomba Estéreo | 94.5 |

**Top 5 géneros por popularidad media:**

| Género | Popularidad |
|---|---|
| pop-film | 59.4 |
| k-pop | 59.2 |
| pop | 58.2 |
| electro | 57.9 |
| house | 57.2 |

**Insight clave:** ningún audio feature individual predice fuertemente la popularidad. La correlación más alta es `instrumentalness` con apenas **0.18**, seguida de `speechiness` (0.09) y `loudness` (0.07). Esto confirma lo observado en el [proyecto de Machine Learning](https://github.com/yerayba-8/spotify-wrapped-analysis): la popularidad en streaming depende más de factores externos (marketing, playlists, viralidad) que de las características sonoras de la canción.

---

## ⚙️ Patrones de Airflow implementados

Más allá del pipeline principal, el repositorio incluye DAGs específicos para demostrar patrones clave de orquestación:

- **XCom** (`01_primer_dag.py`) — paso de datos entre tareas dentro de un mismo pipeline
- **FileSensor** (`03_sensores.py`) — pipeline que espera la llegada de un archivo externo antes de continuar, con conexión a filesystem configurada
- **BranchPythonOperator** (`04_branching.py`) — el pipeline decide su ruta de ejecución según el volumen de datos detectado

---

## 🐳 Cómo ejecutar el proyecto

```bash
# 1. Clonar el repositorio
git clone https://github.com/yerayba-8/airflow-spotify.git
cd airflow-spotify

# 2. Configurar variables de entorno
echo -e "AIRFLOW_UID=$(id -u)" > .env

# 3. Construir la imagen personalizada (incluye pandas, dbt-core, dbt-postgres)
docker compose build

# 4. Inicializar Airflow (solo la primera vez)
docker compose up airflow-init

# 5. Levantar todos los servicios
docker compose up -d

# 6. Acceder a la interfaz
# http://localhost:8080
# Usuario: airflow | Contraseña: airflow
```

Una vez dentro, activa el DAG `05_spotify_dbt_pipeline` y ejecútalo manualmente con el botón ▶️.

---

## 🧱 Problemas reales resueltos durante el desarrollo

Documentado aquí porque forma parte del proceso real de construir este pipeline, no solo el resultado final:

| Problema | Causa | Solución |
|---|---|---|
| `dbt: command not found` | La imagen de Airflow no tenía dbt instalado tras un build con caché desactualizada | Rebuild con `--no-cache` y verificación de logs de instalación |
| Fallo al compilar `psycopg2` | Faltaban las librerías de sistema (`libpq-dev`, `gcc`) necesarias para compilar la dependencia | Instalación de dependencias de sistema en el Dockerfile antes del `pip install` |
| `function round(double precision, integer) does not exist` | PostgreSQL no aplica `ROUND()` con dos argumentos sobre tipos `double precision` | Cast explícito a `::numeric` en todas las agregaciones |
| Test `unique` fallando con 12.865 resultados | Duplicados reales en el dataset de origen | Deduplicación con `ROW_NUMBER()` en el modelo staging |

---

## 👤 Autor

**Yeray Bueno De Arriba**  
Técnico de Sistemas en transición a Data Engineering  
[LinkedIn](https://www.linkedin.com/in/yeray-bueno-de-arriba-807423202) · [GitHub](https://github.com/yerayba-8)

---

*Dataset: [Spotify Tracks Dataset](https://www.kaggle.com/datasets/maharshipandya/-spotify-tracks-dataset) — maharshipandya (Kaggle)*
