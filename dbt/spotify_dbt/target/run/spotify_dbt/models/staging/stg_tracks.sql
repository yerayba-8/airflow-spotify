
  create view "airflow"."spotify"."stg_tracks__dbt_tmp"
    
    
  as (
    -- models/staging/stg_tracks.sql
WITH ranked AS (
    SELECT
        track_id,
        artists,
        album_name,
        track_name,
        popularity,
        duration_ms,
        explicit::boolean,
        danceability,
        energy,
        loudness,
        speechiness,
        acousticness,
        instrumentalness,
        liveness,
        valence,
        tempo,
        LOWER(TRIM(track_genre)) AS track_genre,
        ROW_NUMBER() OVER (
            PARTITION BY track_id 
            ORDER BY popularity DESC
        ) AS rn
    FROM "airflow"."public"."tracks"
    WHERE popularity > 0
      AND track_id IS NOT NULL
      AND artists IS NOT NULL
)

SELECT
    track_id, artists, album_name, track_name, popularity,
    duration_ms, explicit, danceability, energy, loudness,
    speechiness, acousticness, instrumentalness, liveness,
    valence, tempo, track_genre
FROM ranked
WHERE rn = 1
  );