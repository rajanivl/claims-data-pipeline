-- dim_policy: SCD Type 2 built from the daily snapshot files.
-- Grain: one row per policy VERSION. A new version starts on a day the policy changed.
--
-- Steps:
--   1. compare each day's snapshot with the policy's previous day (LAG)
--   2. keep only the days where something changed (that's where a version starts)
--   3. each version ends the day before the next one starts (LEAD)

with snapshots as (
    select * from {{ ref('stg_policies') }}
),

compared as (
    select
        *,
        lag(policy_type) over w as prev_policy_type,
        lag(state)       over w as prev_state,
        lag(deductible)  over w as prev_deductible,
        row_number()     over w as snapshot_number
    from snapshots
    window w as (partition by policy_number order by load_date)
),

version_starts as (
    select *
    from compared
    where snapshot_number = 1                                  -- first time we saw it
       or policy_type is distinct from prev_policy_type
       or state       is distinct from prev_state
       or deductible  is distinct from prev_deductible
),

versions as (
    select
        policy_number,
        policy_type,
        state,
        deductible,
        effective_date,
        -- We have no history before the first snapshot, so the first version
        -- is treated as valid from the start of time.
        case when snapshot_number = 1 then date '1900-01-01' else load_date end   as valid_from,
        lead(load_date) over (partition by policy_number order by load_date)       as next_version_date
    from version_starts
)

select
    md5(policy_number || '|' || valid_from::text)                  as policy_key,   -- surrogate key
    policy_number,                                                                  -- natural key
    policy_type,
    state,
    deductible,
    effective_date,
    valid_from,
    coalesce(next_version_date - 1, date '9999-12-31')             as valid_to,
    next_version_date is null                                      as is_current
from versions
