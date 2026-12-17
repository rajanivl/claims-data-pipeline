-- Each daily snapshot should contain each policy once (the batch loader's job).
select policy_number, load_date, count(*) as rows_that_day
from {{ ref('stg_policies') }}
group by policy_number, load_date
having count(*) > 1
