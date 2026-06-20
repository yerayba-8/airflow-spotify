
  
    

  create  table "airflow"."spotify"."audio_features_summary__dbt_tmp"
  
  
    as
  
  (
    SELECT
    track_genre,
    ROUND(AVG(danceability)::numeric, 3)     AS danceability_media,
    ROUND(AVG(energy)::numeric, 3)           AS energy_media,
    ROUND(AVG(acousticness)::numeric, 3)     AS acousticness_media,
    ROUND(AVG(instrumentalness)::numeric, 3) AS instrumentalness_media,
    ROUND(AVG(valence)::numeric, 3)          AS valence_media,
    ROUND(AVG(tempo)::numeric, 1)            AS tempo_medio,
    COUNT(*)                                 AS total_canciones
FROM "airflow"."spotify"."stg_tracks"
GROUP BY track_genre
ORDER BY total_canciones DESC
  );
  