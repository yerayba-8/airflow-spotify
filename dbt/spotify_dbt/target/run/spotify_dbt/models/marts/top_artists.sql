
  
    

  create  table "airflow"."spotify"."top_artists__dbt_tmp"
  
  
    as
  
  (
    SELECT
    artists,
    COUNT(*)                              AS total_canciones,
    ROUND(AVG(popularity)::numeric, 1)    AS popularidad_media,
    ROUND(MAX(popularity)::numeric, 1)    AS popularidad_maxima
FROM "airflow"."spotify"."stg_tracks"
GROUP BY artists
HAVING COUNT(*) >= 3
ORDER BY popularidad_media DESC
LIMIT 20
  );
  