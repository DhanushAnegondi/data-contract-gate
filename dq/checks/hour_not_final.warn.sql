with finality as (
    select 600000 as lateness_ms, 3600000 as hour_ms
),
processed_files as (
    select f.max_event_ms, f.max_produced_at_ms
    from landing_file as f
    inner join job_watermark as w on w.job = 'hourly' and f.file_id <= w.value
),
event_watermark as (
    select max(least(max_event_ms, max_produced_at_ms)) as event_ms
    from processed_files
)
select 'hour_not_final' as rule_id, h.wiki, h.hour
from wiki_hourly as h
cross join event_watermark as e
cross join finality as f
where not h.final
    and e.event_ms - f.lateness_ms >= extract(epoch from h.hour) * 1000 + f.hour_ms
union all
select 'hourly_watermark_missing', cast(null as text), cast(null as timestamptz)
where exists (select 1 from wiki_hourly)
    and not exists (select 1 from job_watermark where job = 'hourly')
order by wiki, hour
