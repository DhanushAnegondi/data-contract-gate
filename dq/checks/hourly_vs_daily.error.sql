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
),
eligible_days as (
    select d.day
    from daily_days as d
    inner join hourly_watermark as w on w.value >= d.max_file_id
    left join manifest_days as m on m.day = d.day
    where d.max_file_id >= coalesce(m.last_file_id, 0)
),
event_watermark as (
    select max(least(f.max_event_ms, f.max_produced_at_ms)) as event_ms
    from landing_file as f
    inner join hourly_watermark as w on f.file_id <= w.value
),
daily_due_after as (
    select 176400000 as day_24h_plus_max_lateness_24h_plus_1h_ms
),
due_days_without_daily as (
    select distinct cast(h.hour at time zone 'UTC' as date) as day
    from wiki_hourly as h
    cross join event_watermark as e
    cross join daily_due_after as due
    where not exists (
            select 1
            from wiki_daily as d
            where d.day = cast(h.hour at time zone 'UTC' as date)
        )
        and e.event_ms >= extract(epoch from cast(h.hour at time zone 'UTC' as date)) * 1000
            + due.day_24h_plus_max_lateness_24h_plus_1h_ms
),
daily as (
    select
        wd.wiki, wd.day, wd.events, wd.edits, wd.new_pages, wd.bot_events, wd.bytes_delta,
        wd.distinct_editors
    from wiki_daily as wd
    inner join eligible_days as e on e.day = wd.day
),
hourly as (
    select
        wh.wiki,
        cast(wh.hour at time zone 'UTC' as date) as day,
        cast(sum(wh.events) as bigint) as events,
        cast(sum(wh.edits) as bigint) as edits,
        cast(sum(wh.new_pages) as bigint) as new_pages,
        cast(sum(wh.bot_events) as bigint) as bot_events,
        cast(sum(wh.bytes_delta) as bigint) as bytes_delta,
        cast(sum(wh.distinct_editors) as bigint) as editors_sum,
        max(wh.distinct_editors) as editors_max
    from wiki_hourly as wh
    inner join eligible_days as e on e.day = cast(wh.hour at time zone 'UTC' as date)
    group by wh.wiki, cast(wh.hour at time zone 'UTC' as date)
),
paired as (
    select
        coalesce(d.wiki, h.wiki) as wiki,
        coalesce(d.day, h.day) as day,
        d.wiki as daily_wiki,
        h.wiki as hourly_wiki,
        d.events as d_events, h.events as h_events,
        d.edits as d_edits, h.edits as h_edits,
        d.new_pages as d_new_pages, h.new_pages as h_new_pages,
        d.bot_events as d_bot_events, h.bot_events as h_bot_events,
        d.bytes_delta as d_bytes_delta, h.bytes_delta as h_bytes_delta,
        d.distinct_editors as d_editors, h.editors_sum, h.editors_max
    from daily as d
    full outer join hourly as h on h.wiki = d.wiki and h.day = d.day
)
select
    'wiki_missing_in_daily' as rule_id, wiki, day,
    cast(null as bigint) as daily_value, cast(null as bigint) as hourly_value
from paired
where daily_wiki is null
union all
select 'wiki_missing_in_hourly', wiki, day, null, null
from paired
where hourly_wiki is null
union all
select m.rule_id, p.wiki, p.day, m.daily_value, m.hourly_value
from paired as p
cross join lateral (
    values
        ('events_differ', p.d_events, p.h_events),
        ('edits_differ', p.d_edits, p.h_edits),
        ('new_pages_differ', p.d_new_pages, p.h_new_pages),
        ('bot_events_differ', p.d_bot_events, p.h_bot_events),
        ('bytes_delta_differ', p.d_bytes_delta, p.h_bytes_delta)
) as m (rule_id, daily_value, hourly_value)
where p.daily_wiki is not null
    and p.hourly_wiki is not null
    and m.daily_value is distinct from m.hourly_value
union all
select
    'distinct_editors_out_of_range', wiki, day, d_editors,
    case when d_editors < editors_max then editors_max else editors_sum end
from paired
where daily_wiki is not null
    and hourly_wiki is not null
    and (d_editors < editors_max or d_editors > editors_sum)
union all
select 'hourly_watermark_missing', cast(null as text), day, null, null
from daily_days
where not exists (select 1 from hourly_watermark)
union all
select 'daily_missing_for_due_day', cast(null as text), day, null, null
from due_days_without_daily
order by rule_id, wiki, day
