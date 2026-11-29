-- "Label once, categorise forever": a user's label on one transaction applies to every other
-- transaction at the same merchant -- but only when that user's labels for the merchant agree
-- (>= 60%), so one fat-fingered label can't recategorise a whole merchant.
with labelled as (
    select
        merchant.merchant_key,
        labels.user_category
    from {{ ref('stg_user__category_labels') }} as labels
    inner join {{ ref('int_transactions__merchant_normalized') }} as merchant
        on labels.transaction_id = merchant.transaction_id
),

counts as (
    select
        merchant_key,
        user_category,
        count(*) as label_count
    from labelled
    group by merchant_key, user_category
),

ranked as (
    select
        *,
        sum(label_count) over (partition by merchant_key) as total_labels,
        row_number() over (
            partition by merchant_key order by label_count desc, user_category asc
        ) as category_rank
    from counts
)

select
    merchant_key,
    user_category as memory_category,
    label_count as supporting_labels,
    total_labels,
    label_count * 1.0 / total_labels as label_agreement
from ranked
where category_rank = 1 and label_count * 1.0 / total_labels >= 0.6
