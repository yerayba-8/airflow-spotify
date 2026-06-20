
  
    

  create  table "airflow"."spotify"."top_genres__dbt_tmp"
  
  
    as
  
  (
    SELECT
    track_genre,
    COUNT(*)                              AS total_canciones,
    ROUND(AVG(popularity)::numeric, 1)    AS popularidad_media,
    ROUND(AVG(danceability)::numeric, 3)  AS danceability_media,
    ROUND(AVG(energy)::numeric, 3)        AS energy_media
FROM "airflow"."spotify"."stg_tracks"
GROUP BY track_genre
ORDER BY popularidad_media DESC
LIMIT 20
  );
  