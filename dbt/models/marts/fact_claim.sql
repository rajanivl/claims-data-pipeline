-- fact_claim (gold). Grain: one row per CLAIM.
-- Joins each claim to the policy version that was active on the day it was filed (SCD Type 2).

with events as (
    select * from {{ ref('stg_claim_events') }}
),

latest as (
    -- latest event per claim: the Day 2 ROW_NUMBER pattern
    select *
    from (
        select
            *,
            row_number() over (partition by claim_id order by event_time desc, event_id desc) as rn
        from events
    ) ranked
    where rn = 1
),

lifecycle as (
    select
        claim_id,
        min(event_time) filter (where status = 'Filed')    as filed_at,
        min(event_time) filter (where status = 'Paid')     as paid_at,
        count(*)                                           as event_count
    from events
    group by claim_id
)

select
    l.claim_id,
    l.policy_number,
    p.policy_key,
    l.claim_type,
    l.status                                               as current_status,
    l.amount                                               as claim_amount,
    p.deductible                                           as deductible_at_filing,
    lc.filed_at,
    lc.paid_at,
    l.event_time                                           as last_event_at,
    lc.event_count,
    case when lc.paid_at is not null
         then round(extract(epoch from (lc.paid_at - lc.filed_at)) / 86400.0, 1)
    end                                                    as days_to_pay
from latest l
join lifecycle lc on lc.claim_id = l.claim_id
left join {{ ref('dim_policy') }} p
       on p.policy_number = l.policy_number
      and lc.filed_at::date between p.valid_from and p.valid_to
