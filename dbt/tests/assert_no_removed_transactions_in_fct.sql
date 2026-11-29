-- Any transaction whose latest provider event is `removed` must not exist downstream.
with last_event as (
    select transaction_id, event_type
    from {{ ref('stg_bank__transaction_events') }}
    qualify row_number() over (partition by transaction_id order by event_sequence desc) = 1
)
select fct.transaction_id
from {{ ref('fct_transactions') }} as fct
inner join last_event on fct.transaction_id = last_event.transaction_id
where last_event.event_type = 'removed'
