with hourly_watermark as (
    select value
    from job_watermark
    where job = 'hourly'
),
daily_days as (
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
    m.last_file_id as compared_file_id
from daily_days as d
inner join manifest_days as m on m.day = d.day
where m.last_file_id > d.max_file_id
union all
select 'daily_ahead_of_hourly', d.day, d.max_file_id, w.value
from daily_days as d
inner join hourly_watermark as w on d.max_file_id > w.value
union all
select 'daily_without_hourly_watermark', d.day, d.max_file_id, cast(null as bigint)
from daily_days as d
where not exists (select 1 from hourly_watermark)
order by day, rule_id
