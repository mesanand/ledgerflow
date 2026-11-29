-- Data-quality SLA: the share of spend transactions left Uncategorized must stay below
-- var('max_uncategorized_share'). Fails the build -> blocks deploy if the rules/model regress.
select
    count(*) filter (where category = 'Uncategorized') as uncategorized,
    count(*) as total,
    count(*) filter (where category = 'Uncategorized') * 1.0 / count(*) as uncategorized_share
from {{ ref('fct_transactions') }}
where flow_direction = 'outflow'
having count(*) filter (where category = 'Uncategorized') * 1.0 / count(*) > {{ var('max_uncategorized_share') }}
