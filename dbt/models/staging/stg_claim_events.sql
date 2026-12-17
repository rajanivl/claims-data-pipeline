-- Staging (silver): clean names and types, nothing else. One row per claim event.
select
    event_id,
    claim_id,
    policy_number,
    claim_type,
    status,
    amount::numeric(12, 2)        as amount,
    event_time,
    event_time::date              as event_date,
    received_at
from {{ source('raw', 'raw_claim_events') }}
