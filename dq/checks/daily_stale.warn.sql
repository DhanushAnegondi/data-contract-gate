with daily_days as (
    select day, max(max_file_id) as max_file_id
    from wiki_daily
    group by day
),
manifest_days as (
    select
        cast(event_hour at time zone 'UTC' as date) as day,
        max(file_id) as last_file_id
    from landing_file
    group by cast(event_hour at time zone 'UTC' as date)
)
select
    'daily_older_than_manifest' as rule_id,
    d.day,
    d.max_file_id as daily_max_file_id,
    m.last_file_id as manifest_last_file_id
from daily_days as d
inner join manifest_days as m on m.day = d.day
where m.last_file_id > d.max_file_id
order by d.day
