with ordered as (
    select
        consumer_id,
        stream,
        first_offset,
        lag(last_offset) over (partition by consumer_id, stream order by first_offset)
            as previous_last_offset
    from stream_commit
)
select consumer_id, stream, first_offset, previous_last_offset
from ordered
where first_offset <= previous_last_offset
order by consumer_id, stream, first_offset
