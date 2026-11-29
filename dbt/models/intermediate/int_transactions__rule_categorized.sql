-- First-pass categorisation: user label, highest-priority regex rule, and merchant memory.
-- Rules live in a seed so analysts can change categorisation without touching SQL.
-- This model is the feature table the ML categoriser reads between the two build phases.
with txns as (
    select * from {{ ref('int_transactions__merchant_normalized') }}
),

accounts as (
    select
        account_id,
        account_type
    from {{ ref('stg_bank__accounts') }}
),

rules as (
    select * from {{ ref('category_rules') }}
),

rule_matches as (
    select
        txns.transaction_id,
        rules.rule_id,
        rules.category
    from txns
    inner join rules
        on
            regexp_matches(txns.merchant_key || ' | ' || upper(txns.raw_description), rules.match_pattern)
            and rules.flow_direction in ('any', txns.flow_direction)
    qualify row_number() over (
        partition by txns.transaction_id order by rules.priority, rules.rule_id
    ) = 1
),

labels as (
    select
        transaction_id,
        user_category
    from {{ ref('stg_user__category_labels') }}
),

memory as (
    select
        merchant_key,
        memory_category
    from {{ ref('int_merchant_label_memory') }}
)

select
    txns.*,
    accounts.account_type,
    labels.user_category,
    rule_matches.rule_id as matched_rule_id,
    rule_matches.category as rule_category,
    memory.memory_category
from txns
left join accounts on txns.account_id = accounts.account_id
left join rule_matches on txns.transaction_id = rule_matches.transaction_id
left join labels on txns.transaction_id = labels.transaction_id
left join memory on txns.merchant_key = memory.merchant_key
