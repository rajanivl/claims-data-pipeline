-- Claim amounts must be positive (the consumer's validation should guarantee this).
select claim_id, claim_amount
from {{ ref('fact_claim') }}
where claim_amount <= 0
