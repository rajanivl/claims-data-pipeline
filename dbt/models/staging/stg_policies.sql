-- Staging (silver): one row per policy per daily snapshot (load_date).
select
    policy_number,
    policy_type,
    state,
    deductible,
    effective_date,
    load_date
from {{ source('raw', 'raw_policies') }}
