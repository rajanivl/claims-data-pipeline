-- SCD Type 2 rule: every policy has exactly ONE current version.
-- A dbt "singular" test passes when this query returns no rows.
select policy_number, count(*) as current_versions
from {{ ref('dim_policy') }}
where is_current
group by policy_number
having count(*) <> 1
