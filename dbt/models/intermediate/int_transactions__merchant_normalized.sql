-- Derive a stable merchant key from the raw descriptor. The bank's merchant_name
-- enrichment is patchy (null for most local merchants, back-filled later via `modified`
-- events), so the descriptor is the primary signal and enrichment is kept for display.
with txns as (
    select * from {{ ref('int_transactions__current_state') }}
)

select
    txns.*,
    coalesce(nullif({{ normalize_merchant('raw_description') }}, ''), 'UNKNOWN') as merchant_key,
    case when txns.amount >= 0 then 'inflow' else 'outflow' end as flow_direction,
    abs(txns.amount) as abs_amount
from txns
