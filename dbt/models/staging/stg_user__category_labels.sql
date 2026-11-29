select
    transaction_id,
    trim(category) as user_category,
    cast(labeled_at as date) as labeled_at,
    labeled_by
from {{ source('user', 'category_labels') }}
