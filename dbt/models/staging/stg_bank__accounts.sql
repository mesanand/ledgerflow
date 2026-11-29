select
    account_id,
    name as account_name,
    official_name,
    type as account_type,
    subtype as account_subtype,
    mask as account_mask,
    institution as institution_name,
    _loaded_at as loaded_at
from {{ source('bank', 'accounts') }}
