with hourly as (
    select wiki, hour, events, edits, new_pages, bot_events, distinct_editors
    from wiki_hourly
)
select 'negative_measure' as rule_id, wiki, hour
from hourly
where least(events, edits, new_pages, bot_events, distinct_editors) < 0
union all
select 'edits_new_pages_exceed_events', wiki, hour
from hourly
where edits + new_pages > events
union all
select 'bot_events_exceed_events', wiki, hour
from hourly
where bot_events > events
union all
select 'distinct_editors_exceed_events', wiki, hour
from hourly
where distinct_editors > events
union all
select 'empty_wiki', wiki, hour
from hourly
where wiki = ''
order by rule_id, wiki, hour
