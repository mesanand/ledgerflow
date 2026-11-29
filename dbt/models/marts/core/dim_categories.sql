select
    category,
    category_group,
    is_essential,
    monthly_budget,
    category_group not in ('income', 'transfer') as is_spend_category
from {{ ref('categories') }}
