select anomalies.anomaly_id
from {{ ref('fct_transaction_anomalies') }} as anomalies
inner join {{ ref('fct_transactions') }} as fct on anomalies.transaction_id = fct.transaction_id
where fct.flow_direction != 'outflow' or anomalies.spend_amount <= 0
