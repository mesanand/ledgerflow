-- Date spine covering the data range plus 90 days of runway for forecasts / next-expected dates.
with bounds as (
    select
        min(transaction_date) as start_date,
        max(transaction_date) + interval 90 day as end_date
    from {{ ref('int_transactions__current_state') }}
),

spine as (
    select cast(spine_day.d as date) as date_day
    from bounds,
        generate_series(bounds.start_date, bounds.end_date, interval 1 day) as spine_day (d)
)

select
    date_day,
    cast(date_trunc('month', date_day) as date) as month_start,
    cast(date_trunc('week', date_day) as date) as week_start,
    extract(year from date_day) as year_number,
    extract(month from date_day) as month_number,
    extract(isodow from date_day) as iso_day_of_week,
    extract(isodow from date_day) in (6, 7) as is_weekend,
    strftime(date_day, '%Y-%m') as year_month
from spine
