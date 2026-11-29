-- One row per normalised merchant with lifetime stats and its dominant category.
with txns as (
    select * from {{ ref('fct_transactions') }}
)

select
    merchant_key,
    mode(merchant_name) as merchant_name,
    mode(category) as primary_category,
    count(*) as transaction_count,
    sum(net_spend_amount) as lifetime_net_spend,
    median(abs(amount)) as median_amount,
    min(transaction_date) as first_seen_date,
    max(transaction_date) as last_seen_date,
    count(distinct category) > 1 as has_mixed_categories
from txns
group by merchant_key
