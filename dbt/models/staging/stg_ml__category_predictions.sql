select
    transaction_id,
    predicted_category as ml_category,
    cast(confidence as double) as ml_confidence,
    model_version as ml_model_version,
    predicted_at as ml_predicted_at
from {{ source('ml', 'category_predictions') }}
