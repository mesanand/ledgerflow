-- Grain: one row per live transaction (pending + posted). Contract-enforced: column names
-- and types are an API for the dashboard and anything downstream.
--
-- Materialised as a full table, not incremental, on purpose: CDC `removed` / `modified`
-- events can touch any historical row, so a naive append-incremental would silently keep
-- deleted transactions. See ARCHITECTURE.md for the incremental strategy at scale.
with txns as (
    select * from {{ ref('int_transactions__categorized') }}
),

categories as (
    select * from {{ ref('categories') }}
)

select
    cast(txns.transaction_id as varchar) as transaction_id,
    cast(txns.account_id as varchar) as account_id,
    cast(txns.account_type as varchar) as account_type,
    cast(txns.transaction_date as date) as transaction_date,
    cast(txns.authorized_date as date) as authorized_date,
    cast(date_trunc('month', txns.transaction_date) as date) as transaction_month,
    cast(txns.amount as decimal(12, 2)) as amount,
    cast(txns.flow_direction as varchar) as flow_direction,
    -- Net spend: outflows positive, refunds negative, zero for income/transfers.
    cast(
        case when categories.category_group in ('income', 'transfer') then 0 else -txns.amount end
        as decimal(12, 2)
    ) as net_spend_amount,
    cast(categories.category_group not in ('income', 'transfer') as boolean) as is_spend,
    cast(categories.category_group = 'transfer' as boolean) as is_transfer,
    cast(txns.flow_direction = 'inflow' and categories.category_group not in ('income', 'transfer') as boolean)
        as is_refund,
    cast(txns.merchant_key as varchar) as merchant_key,
    cast(coalesce(txns.bank_merchant_name, txns.merchant_key) as varchar) as merchant_name,
    cast(txns.raw_description as varchar) as raw_description,
    cast(txns.category as varchar) as category,
    cast(categories.category_group as varchar) as category_group,
    cast(txns.category_source as varchar) as category_source,
    cast(txns.matched_rule_id as varchar) as matched_rule_id,
    cast(txns.ml_category as varchar) as ml_category,
    cast(txns.ml_confidence as double) as ml_confidence,
    cast(txns.is_pending as boolean) as is_pending,
    cast(txns.payment_channel as varchar) as payment_channel,
    cast(txns.last_loaded_at as timestamp) as last_loaded_at
from txns
inner join categories on txns.category = categories.category
