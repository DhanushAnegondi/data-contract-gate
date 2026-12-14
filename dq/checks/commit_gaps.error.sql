with ordered as (
    select
        consumer_id,
        stream,
        first_offset,
        lag(last_offset) over (partition by consumer_id, stream order by first_offset) + 1
            as expected_first_offset
    from stream_commit
)
select
    case when first_offset > expected_first_offset then 'offset_gap' else 'offset_overlap' end
        as rule_id,
    consumer_id,
    stream,
    first_offset,
    expected_first_offset
from ordered
where first_offset <> expected_first_offset
order by consumer_id, stream, first_offset
