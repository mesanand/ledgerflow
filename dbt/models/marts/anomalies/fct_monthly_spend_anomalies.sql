-- Month-level spikes: a category's monthly spend vs its trailing 6-month mean / stddev.
-- Catches "slow leak" overspending that no single transaction would flag.
with monthly as (
    select * from {{ ref('fct_monthly_category_spend') }}
),

windowed as (
    select
        *,
        avg(net_spend) over w as trailing_mean,
        stddev_samp(net_spend) over w as trailing_stddev,
        count(*) over w as trailing_months
    from monthly
    window w as (partition by category order by spend_month rows between 6 preceding and 1 preceding)
)

select
    spend_month,
    category,
    net_spend,
    trailing_mean,
    trailing_stddev,
    (net_spend - trailing_mean) / nullif(trailing_stddev, 0) as z_score,
    net_spend - trailing_mean as excess_spend,
    printf(
        '%s spend of $%.0f is $%.0f above its 6-month average ($%.0f)',
        category, net_spend, net_spend - trailing_mean, trailing_mean
    ) as reason
from windowed
where
    trailing_months >= 4
    and (net_spend - trailing_mean) / nullif(trailing_stddev, 0) > 3
    and net_spend - trailing_mean > 50
