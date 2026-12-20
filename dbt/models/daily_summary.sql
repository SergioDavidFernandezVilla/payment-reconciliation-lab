select business_day, count(*) as total_orders,
    count(*) filter (where status = 'matched') as matched,
    count(*) filter (where status = 'missing_order') as missing_order,
    count(*) filter (where status = 'missing_payment') as missing_payment,
    count(*) filter (where status = 'currency_mismatch') as currency_mismatch,
    count(*) filter (where status = 'amount_mismatch') as amount_mismatch
from {{ ref('reconciled_orders') }}
group by business_day