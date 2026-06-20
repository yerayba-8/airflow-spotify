-- Top géneros por popularidad media
SELECT
    track_genre,
    COUNT(*)                    AS total_canciones,
    ROUND(AVG(popularity), 1)   AS popularidad_media,
    ROUND(AVG(danceability), 3) AS danceability_media,
    ROUND(AVG(energy), 3)       AS energy_media
FROM "airflow"."spotify"."stg_tracks"
GROUP BY track_genre
ORDER BY popularidad_media DESC
LIMIT 20