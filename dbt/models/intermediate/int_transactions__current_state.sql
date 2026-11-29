-- Collapse the CDC event stream to the current state of every transaction.
--   * latest event per transaction_id wins (event_sequence preserves provider order)
--   * transactions whose latest event is `removed` are dropped
--   * defensive: a pending row is also dropped if a posted row already references it,
--     even if the provider never sent the `removed` event (real feeds do this)
with events as (
    select * from {{ ref('stg_bank__transaction_events') }}
),

latest as (
    select *
    from events
    qualify row_number() over (partition by transaction_id order by event_sequence desc) = 1
),

live as (
    select * from latest
    where event_type != 'removed'
),

superseded_pending as (
    select distinct pending_transaction_id as superseded_id
    from live
    where pending_transaction_id is not null
)

select
    live.transaction_id,
    live.account_id,
    live.amount,
    live.currency_code,
    live.transaction_date,
    coalesce(live.authorized_date, live.transaction_date) as authorized_date,
    live.raw_description,
    live.bank_merchant_name,
    live.is_pending,
    live.pending_transaction_id,
    live.payment_channel,
    live.event_type as last_event_type,
    live.event_sequence as last_event_sequence,
    live.loaded_at as last_loaded_at
from live
left join superseded_pending
    on live.transaction_id = superseded_pending.superseded_id
where superseded_pending.superseded_id is null
