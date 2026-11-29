-- Card payments and checking<->savings sweeps have two legs that must net to zero each month.
-- A non-zero month means a dropped/duplicated leg in ingestion or a broken CDC merge.
-- The last 3 days are excluded: legs can legitimately land in different syncs while settling.
select
    transaction_month,
    sum(amount) as imbalance
from {{ ref('fct_transactions') }}
where
    matched_rule_id in ('r_cc_payment', 'r_internal_xfer')
    and transaction_date <= (select max(transaction_date) from {{ ref('fct_transactions') }}) - interval 3 day
group by transaction_month
having abs(sum(amount)) > 0.01
