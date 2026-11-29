-- Row count and money must survive every transformation between CDC resolution and the fact.
with source_side as (
    select count(*) as n, sum(amount) as total from {{ ref('int_transactions__current_state') }}
),
fact_side as (
    select count(*) as n, sum(amount) as total from {{ ref('fct_transactions') }}
)
select *
from source_side, fact_side
where source_side.n != fact_side.n or abs(source_side.total - fact_side.total) > 0.01
