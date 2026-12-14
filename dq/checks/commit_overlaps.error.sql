with ordered as (
    select
        consumer_id,
        stream,
        first_offset,
        max(last_offset) over (
            partition by consumer_id, stream
            order by first_offset
            rows between unbounded preceding and 1 preceding
        ) as previous_max_last_offset
    from stream_commit
)
select
    'offset_overlap' as rule_id,
    consumer_id,
    stream,
    first_offset,
    previous_max_last_offset
from ordered
where first_offset <= previous_max_last_offset
order by consumer_id, stream, first_offset
