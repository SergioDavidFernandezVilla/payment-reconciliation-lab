select business_day, order_id
from {{ ref('reconciled_orders') }}
group by business_day, order_id
having count(*) <> 1