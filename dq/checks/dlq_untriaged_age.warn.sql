select 'untriaged_over_24h' as rule_id, dlq_key, stage, failed_at
from dlq_index
where triage is null
    and failed_at < now() - interval '24 hours'
order by failed_at, dlq_key
