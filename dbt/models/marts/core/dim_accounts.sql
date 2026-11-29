with accounts as (
    select * from {{ ref('stg_bank__accounts') }}
),

activity as (
    select
        account_id,
        count(*) as transaction_count,
        min(transaction_date) as first_transaction_date,
        max(transaction_date) as last_transaction_date,
        sum(amount) as net_flow
    from {{ ref('int_transactions__current_state') }}
    group by account_id
)

select
    accounts.account_id,
    accounts.account_name,
    accounts.official_name,
    accounts.account_type,
    accounts.account_subtype,
    accounts.account_mask,
    accounts.institution_name,
    coalesce(activity.transaction_count, 0) as transaction_count,
    activity.first_transaction_date,
    activity.last_transaction_date,
    coalesce(activity.net_flow, 0) as net_flow
from accounts
left join activity on accounts.account_id = activity.account_id
