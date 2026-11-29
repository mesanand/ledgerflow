-- Final category resolution:
--   user label > rule > merchant memory > confident ML prediction > Uncategorized.
-- `category_source` is kept so analysts (and the dashboard) can audit where every
-- category came from and how much the model is actually carrying.
with rule_categorized as (
    select * from {{ ref('int_transactions__rule_categorized') }}
),

ml as (
    select * from {{ ref('stg_ml__category_predictions') }}
)

select
    rule_categorized.*,
    ml.ml_category,
    ml.ml_confidence,
    ml.ml_model_version,
    case
        when rule_categorized.user_category is not null then rule_categorized.user_category
        when rule_categorized.rule_category is not null then rule_categorized.rule_category
        when rule_categorized.memory_category is not null then rule_categorized.memory_category
        when ml.ml_confidence >= {{ var('ml_confidence_threshold') }} then ml.ml_category
        else 'Uncategorized'
    end as category,
    case
        when rule_categorized.user_category is not null then 'user'
        when rule_categorized.rule_category is not null then 'rule'
        when rule_categorized.memory_category is not null then 'merchant_memory'
        when ml.ml_confidence >= {{ var('ml_confidence_threshold') }} then 'ml'
        else 'unresolved'
    end as category_source
from rule_categorized
left join ml on rule_categorized.transaction_id = ml.transaction_id
