select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select track_genre
from "airflow"."spotify"."stg_tracks"
where track_genre is null



      
    ) dbt_internal_test