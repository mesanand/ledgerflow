-- Grain: month. Income vs spend vs savings rate; transfers excluded from both sides.
with txns as (
    select * from {{ ref('fct_transactions') }}
)

select
    transaction_month as cashflow_month,
    sum(case when category_group = 'income' then amount else 0 end) as income,
    sum(net_spend_amount) as net_spend,
    sum(case when category_group in ('fixed', 'essential') then net_spend_amount else 0 end) as essential_spend,
    sum(case when category_group = 'discretionary' then net_spend_amount else 0 end) as discretionary_spend,
    sum(case when category_group = 'income' then amount else 0 end) - sum(net_spend_amount) as net_cashflow,
    (sum(case when category_group = 'income' then amount else 0 end) - sum(net_spend_amount))
    / nullif(sum(case when category_group = 'income' then amount else 0 end), 0) as savings_rate,
    count(*) as transaction_count,
    sum(case when category = 'Uncategorized' then 1 else 0 end) as uncategorized_count
from txns
group by transaction_month
