-- SCD Type 2 rule: a policy's versions must not overlap in time,
-- otherwise a claim could join to two versions (fan-out, Day 3).
select a.policy_number, a.valid_from, b.valid_from as overlapping_from
from {{ ref('dim_policy') }} a
join {{ ref('dim_policy') }} b
  on a.policy_number = b.policy_number
 and a.policy_key <> b.policy_key
 and a.valid_from <= b.valid_to
 and b.valid_from <= a.valid_to
