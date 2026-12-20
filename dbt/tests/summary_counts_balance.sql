select *
from {{ ref('daily_summary') }}
where total_orders <> matched + missing_order + missing_payment + currency_mismatch + amount_mismatch