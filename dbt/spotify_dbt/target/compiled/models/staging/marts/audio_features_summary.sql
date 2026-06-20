-- Resumen de audio features por género
SELECT
    track_genre,
    ROUND(AVG(danceability), 3)     AS danceability_media,
    ROUND(AVG(energy), 3)           AS energy_media,
    ROUND(AVG(acousticness), 3)     AS acousticness_media,
    ROUND(AVG(instrumentalness), 3) AS instrumentalness_media,
    ROUND(AVG(valence), 3)          AS valence_media,
    ROUND(AVG(tempo), 1)            AS tempo_medio,
    COUNT(*)                        AS total_canciones
FROM "airflow"."spotify"."stg_tracks"
GROUP BY track_genre
ORDER BY total_canciones DESC