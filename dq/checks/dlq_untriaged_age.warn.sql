-- 24 hours is the v1 contract slaProperties dlqTriage (1 d); the dq runner passes no parameters
select 'untriaged_over_24h' as rule_id, dlq_key, stage, failed_at
from dlq_index
where triage is null
    and failed_at < now() - interval '24 hours'
order by failed_at, dlq_key
