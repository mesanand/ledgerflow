-- Detect subscriptions / bills: merchants charged on a regular cadence.
-- For fixed-price subscriptions, surface the most recent price change (e.g. a streaming
-- price hike) -- variable bills like electricity change every month, so they don't count.
with spend as (
    select
        merchant_key,
        merchant_name,
        category,
        transaction_date,
        -amount as charge_amount
    from {{ ref('fct_transactions') }}
    where flow_direction = 'outflow' and is_spend and not is_pending
),

ordered as (
    select
        *,
        transaction_date - lag(transaction_date) over (
            partition by merchant_key order by transaction_date
        ) as gap_days,
        lag(charge_amount) over (partition by merchant_key order by transaction_date) as prior_amount,
        row_number() over (partition by merchant_key order by transaction_date desc) as recency_rank
    from spend
),

stats as (
    select
        merchant_key,
        mode(merchant_name) as merchant_name,
        mode(category) as category,
        count(*) as charge_count,
        median(gap_days) as median_gap_days,
        stddev_samp(gap_days) as gap_stddev_days,
        median(charge_amount) as typical_amount,
        stddev_samp(charge_amount) / nullif(avg(charge_amount), 0) as amount_cv,
        -- share of charges identical to the previous one: ~1.0 for subscriptions
        avg(case when abs(charge_amount - prior_amount) <= 0.01 then 1.0 else 0.0 end)
            filter (where prior_amount is not null) as repeat_price_share,
        max(case when recency_rank = 1 then charge_amount end) as last_amount,
        min(transaction_date) as first_charge_date,
        max(transaction_date) as last_charge_date
    from ordered
    group by merchant_key
    having count(*) >= 4
),

latest_change as (
    select
        merchant_key,
        transaction_date as price_change_date,
        prior_amount as price_before_change,
        charge_amount as price_after_change
    from ordered
    where prior_amount is not null and abs(charge_amount - prior_amount) > 0.01
    qualify row_number() over (partition by merchant_key order by transaction_date desc) = 1
),

classified as (
    select
        stats.*,
        stats.repeat_price_share >= 0.8 as is_fixed_price,
        case
            when stats.median_gap_days between 6 and 8 then 'weekly'
            when stats.median_gap_days between 13 and 16 then 'biweekly'
            when stats.median_gap_days between 26 and 34 then 'monthly'
            when stats.median_gap_days between 355 and 375 then 'annual'
        end as cadence
    from stats
)

select
    classified.merchant_key,
    classified.merchant_name,
    classified.category,
    classified.cadence,
    classified.is_fixed_price,
    classified.charge_count,
    classified.typical_amount,
    classified.last_amount,
    case
        classified.cadence
        when 'weekly' then classified.last_amount * 52 / 12
        when 'biweekly' then classified.last_amount * 26 / 12
        when 'monthly' then classified.last_amount
        when 'annual' then classified.last_amount / 12
    end as monthly_equivalent_cost,
    classified.is_fixed_price and latest_change.merchant_key is not null as has_price_change,
    case when classified.is_fixed_price then latest_change.price_change_date end as price_change_date,
    case when classified.is_fixed_price then latest_change.price_before_change end as price_before_change,
    case when classified.is_fixed_price then latest_change.price_after_change end as price_after_change,
    case
        when classified.is_fixed_price
            then round(
                100.0 * (latest_change.price_after_change - latest_change.price_before_change)
                / nullif(latest_change.price_before_change, 0),
                1
            )
    end as price_change_pct,
    classified.first_charge_date,
    classified.last_charge_date,
    cast(classified.last_charge_date + cast(round(classified.median_gap_days) as integer) as date)
        as next_expected_date
from classified
left join latest_change on classified.merchant_key = latest_change.merchant_key
where
    classified.cadence is not null
    and coalesce(classified.gap_stddev_days, 0) / classified.median_gap_days < 0.25
    and (classified.is_fixed_price or coalesce(classified.amount_cv, 0) < 0.30)
