-- Grain: month x spend category. Zero-filled so month-over-month maths never skips a gap.
with txns as (
    select * from {{ ref('fct_transactions') }}
    where is_spend
),

months as (
    select distinct month_start as spend_month
    from {{ ref('dim_date') }}
    where month_start <= (select max(txns.transaction_month) from txns)
),

categories as (
    select * from {{ ref('dim_categories') }}
    where is_spend_category
),

spend as (
    select
        transaction_month as spend_month,
        category,
        sum(net_spend_amount) as net_spend,
        count(*) as transaction_count,
        sum(case when is_refund then -net_spend_amount else 0 end) as refunds
    from txns
    group by transaction_month, category
),

filled as (
    select
        months.spend_month,
        categories.category,
        categories.category_group,
        categories.is_essential,
        categories.monthly_budget,
        coalesce(spend.net_spend, 0) as net_spend,
        coalesce(spend.transaction_count, 0) as transaction_count,
        coalesce(spend.refunds, 0) as refunds
    from months
    cross join categories
    left join spend
        on months.spend_month = spend.spend_month and categories.category = spend.category
)

select
    spend_month,
    category,
    category_group,
    is_essential,
    net_spend,
    transaction_count,
    refunds,
    monthly_budget,
    net_spend - monthly_budget as budget_variance,
    case when monthly_budget > 0 then net_spend / monthly_budget end as budget_utilisation,
    lag(net_spend) over (partition by category order by spend_month) as prior_month_spend,
    avg(net_spend) over (
        partition by category order by spend_month rows between 3 preceding and 1 preceding
    ) as trailing_3m_avg_spend,
    net_spend - lag(net_spend) over (partition by category order by spend_month) as mom_change
from filled
