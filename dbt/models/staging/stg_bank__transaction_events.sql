-- Typed, cleaned CDC events. One row per event; state is resolved in intermediate.
with source as (
    select * from {{ source('bank', 'transaction_events') }}
)

select
    event_id,
    event_sequence,
    event_type,
    sync_batch_id,
    transaction_id,
    account_id,
    -- Plaid convention is positive = money out. Flip once, here, so every downstream
    -- model can use the intuitive sign: inflow > 0, outflow < 0.
    cast(-amount as decimal(12, 2)) as amount,
    upper(iso_currency_code) as currency_code,
    cast(posted_date as date) as transaction_date,
    cast(authorized_date as date) as authorized_date,
    trim(regexp_replace(raw_description, '\s+', ' ', 'g')) as raw_description,
    nullif(trim(merchant_name), '') as bank_merchant_name,
    coalesce(is_pending, false) as is_pending,
    pending_transaction_id,
    coalesce(payment_channel, 'other') as payment_channel,
    _extracted_at as extracted_at,
    _loaded_at as loaded_at
from source
