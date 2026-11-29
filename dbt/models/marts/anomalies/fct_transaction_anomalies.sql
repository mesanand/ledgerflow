{#-
  Transaction-level anomaly detection. Three independent, explainable detectors:

  1. amount_outlier      Robust z-score of log(amount) vs a trailing baseline (median + MAD,
                         Iglewicz & Hoaglin). Baseline is the *merchant's* own history when it
                         has enough (a $340 Trader Joe's run is odd even though Costco trips
                         make $340 normal for Groceries), else the category's. A flag needs
                         consensus: robust z > threshold AND above the Q3 + 3*IQR fence AND a
                         material dollar excess -- a $9 latte is not worth an alert.
                         Log space: spend is right-skewed (~lognormal). MAD, not stddev: one
                         past spike must not inflate the baseline and mask the next one.
  2. duplicate_charge    Same account + merchant + exact amount within N days.
  3. new_merchant_large  First-ever charge at a merchant that is a large multiple of the
                         trailing p90 of *all* variable spend. Deliberately category-agnostic:
                         unknown merchants are usually uncategorised, which is exactly when
                         they are most suspicious. Trusted travel vendors are exempt.

  Grain: (transaction_id, anomaly_type). A transaction can trip several detectors.
-#}
{%- set lookback = var('anomaly_lookback_days') -%}
{%- set z_threshold = var('anomaly_robust_z_threshold') -%}

with spend as (
    select
        transaction_id,
        account_id,
        transaction_date,
        merchant_key,
        merchant_name,
        category,
        category_group,
        category_source,
        -amount as spend_amount,
        ln(-amount) as log_spend
    from {{ ref('fct_transactions') }}
    where flow_direction = 'outflow' and is_spend and amount < 0
),

-- Variable spend only. Fixed bills and detected subscriptions (e.g. a $24.99 gym membership)
-- are excluded: their near-zero variance would collapse the category baseline, and they are
-- monitored for price changes in fct_recurring_charges instead.
recurring as (
    select merchant_key from {{ ref('fct_recurring_charges') }}
),

variable_spend as (
    select spend.*
    from spend
    left join recurring on spend.merchant_key = recurring.merchant_key
    where
        spend.category_group in ('essential', 'discretionary', 'unknown')
        and recurring.merchant_key is null
),

history_pairs as (
    select
        cur.transaction_id,
        'merchant' as baseline_level,
        hist.log_spend,
        hist.spend_amount
    from variable_spend as cur
    inner join variable_spend as hist
        on
            cur.merchant_key = hist.merchant_key
            and hist.transaction_date >= cur.transaction_date - interval {{ lookback }} day
            and cur.transaction_date > hist.transaction_date
    union all
    select
        cur.transaction_id,
        'category' as baseline_level,
        hist.log_spend,
        hist.spend_amount
    from variable_spend as cur
    inner join variable_spend as hist
        on
            cur.category = hist.category
            and hist.transaction_date >= cur.transaction_date - interval {{ lookback }} day
            and cur.transaction_date > hist.transaction_date
),

baseline as (
    select
        transaction_id,
        baseline_level,
        count(*) as history_count,
        median(log_spend) as median_log_spend,
        median(spend_amount) as median_amount,
        quantile_cont(spend_amount, 0.25) as q1_amount,
        quantile_cont(spend_amount, 0.75) as q3_amount
    from history_pairs
    group by transaction_id, baseline_level
),

baseline_mad as (
    select
        history_pairs.transaction_id,
        history_pairs.baseline_level,
        median(abs(history_pairs.log_spend - baseline.median_log_spend)) as mad_log_spend
    from history_pairs
    inner join baseline
        on
            history_pairs.transaction_id = baseline.transaction_id
            and history_pairs.baseline_level = baseline.baseline_level
    group by history_pairs.transaction_id, history_pairs.baseline_level
),

chosen_baseline as (
    select
        baseline.*,
        -- Floor the MAD so fixed-price merchants (MAD = 0) still produce a finite score.
        greatest(baseline_mad.mad_log_spend, {{ var('anomaly_min_mad_log') }}) as mad_log_spend
    from baseline
    inner join baseline_mad
        on
            baseline.transaction_id = baseline_mad.transaction_id
            and baseline.baseline_level = baseline_mad.baseline_level
    where
        (baseline.baseline_level = 'merchant' and baseline.history_count >= {{ var('anomaly_min_merchant_history') }})
        or (baseline.baseline_level = 'category' and baseline.history_count >= {{ var('anomaly_min_history') }})
    qualify row_number() over (
        partition by baseline.transaction_id
        order by case baseline.baseline_level when 'merchant' then 0 else 1 end
    ) = 1
),

scored as (
    select
        variable_spend.*,
        chosen_baseline.baseline_level,
        chosen_baseline.history_count,
        chosen_baseline.median_amount,
        chosen_baseline.q3_amount + 3 * (chosen_baseline.q3_amount - chosen_baseline.q1_amount) as iqr_upper_fence,
        0.6745 * (variable_spend.log_spend - chosen_baseline.median_log_spend)
        / chosen_baseline.mad_log_spend as robust_z
    from variable_spend
    inner join chosen_baseline on variable_spend.transaction_id = chosen_baseline.transaction_id
),

amount_outliers as (
    select
        transaction_id,
        'amount_outlier' as anomaly_type,
        robust_z as anomaly_score,
        median_amount as baseline_amount,
        {{ z_threshold }} as score_threshold,
        printf(
            '$%.2f is %.1f robust SDs above the %s median of $%.2f (%s baseline, %d txns, last %d days; IQR fence $%.2f)',
            spend_amount, robust_z, case baseline_level when 'merchant' then merchant_name else category end,
            median_amount, baseline_level, history_count, {{ lookback }}, iqr_upper_fence
        ) as reason
    from scored
    where
        robust_z > {{ z_threshold }}
        and spend_amount > iqr_upper_fence
        and spend_amount - median_amount >= {{ var('anomaly_min_excess_amount') }}
),

duplicates as (
    select
        later.transaction_id,
        'duplicate_charge' as anomaly_type,
        cast(later.transaction_date - earlier.transaction_date as double) as anomaly_score,
        earlier.spend_amount as baseline_amount,
        cast({{ var('duplicate_window_days') }} as double) as score_threshold,
        printf(
            'Same $%.2f charge at %s on the same account %d day(s) after transaction %s',
            later.spend_amount, later.merchant_name,
            later.transaction_date - earlier.transaction_date, earlier.transaction_id
        ) as reason,
        earlier.transaction_id as related_transaction_id
    from spend as later
    inner join spend as earlier
        on
            later.account_id = earlier.account_id
            and later.merchant_key = earlier.merchant_key
            and later.spend_amount = earlier.spend_amount
            and later.transaction_id != earlier.transaction_id
            and later.transaction_date between earlier.transaction_date
            and earlier.transaction_date + interval {{ var('duplicate_window_days') }} day
            and (
                later.transaction_date > earlier.transaction_date
                or (later.transaction_date = earlier.transaction_date and later.transaction_id > earlier.transaction_id)
            )
    where later.spend_amount >= {{ var('duplicate_min_amount') }}
    qualify row_number() over (partition by later.transaction_id order by earlier.transaction_date desc) = 1
),

merchant_first_seen as (
    select
        merchant_key,
        min(transaction_date) as first_seen_date
    from {{ ref('fct_transactions') }}
    group by merchant_key
),

global_baseline as (
    select
        cur.transaction_id,
        count(*) as history_count,
        quantile_cont(hist.spend_amount, 0.90) as p90_amount
    from variable_spend as cur
    inner join variable_spend as hist
        on
            hist.transaction_date >= cur.transaction_date - interval {{ lookback }} day
            and cur.transaction_date > hist.transaction_date
    group by cur.transaction_id
),

new_merchant_large as (
    select
        variable_spend.transaction_id,
        'new_merchant_large' as anomaly_type,
        variable_spend.spend_amount / global_baseline.p90_amount as anomaly_score,
        global_baseline.p90_amount as baseline_amount,
        cast({{ var('new_merchant_multiple_of_p90') }} as double) as score_threshold,
        printf(
            'First-ever charge at %s: $%.2f is %.1fx the p90 of all variable spend ($%.2f, last %d days)',
            variable_spend.merchant_name, variable_spend.spend_amount,
            variable_spend.spend_amount / global_baseline.p90_amount, global_baseline.p90_amount, {{ lookback }}
        ) as reason
    from variable_spend
    inner join merchant_first_seen
        on
            variable_spend.merchant_key = merchant_first_seen.merchant_key
            and variable_spend.transaction_date = merchant_first_seen.first_seen_date
    inner join global_baseline on variable_spend.transaction_id = global_baseline.transaction_id
    where
        global_baseline.history_count >= {{ var('anomaly_min_history') }} * 4
        and variable_spend.spend_amount > {{ var('new_merchant_multiple_of_p90') }} * global_baseline.p90_amount
        -- One-off travel vendors are expected; exempt them only when the category is trusted.
        and not (
            variable_spend.category = 'Travel'
            and variable_spend.category_source in ('user', 'rule', 'merchant_memory')
        )
),

unioned as (
    select
        *,
        cast(null as varchar) as related_transaction_id
    from amount_outliers
    union all
    select * from duplicates
    union all
    select
        *,
        cast(null as varchar) as related_transaction_id
    from new_merchant_large
)

select
    {{ dbt_utils.generate_surrogate_key(['unioned.transaction_id', 'unioned.anomaly_type']) }} as anomaly_id,
    unioned.transaction_id,
    unioned.anomaly_type,
    spend.transaction_date,
    spend.account_id,
    spend.merchant_key,
    spend.merchant_name,
    spend.category,
    spend.spend_amount,
    round(unioned.anomaly_score, 3) as anomaly_score,
    unioned.baseline_amount,
    unioned.score_threshold,
    case
        when unioned.anomaly_type in ('duplicate_charge', 'new_merchant_large') then 'high'
        when unioned.anomaly_score > 2 * unioned.score_threshold then 'high'
        else 'medium'
    end as severity,
    unioned.reason,
    unioned.related_transaction_id
from unioned
inner join spend on unioned.transaction_id = spend.transaction_id
