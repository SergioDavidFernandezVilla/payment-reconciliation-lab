with totals as (
    select business_day, order_id,
        count(*) filter (where kind = 'order') as orders,
        count(*) filter (where kind = 'payment') as payments,
        count(distinct currency) as currencies,
        sum(amount_minor) filter (where kind = 'order') as due_minor,
        sum(amount_minor) filter (where kind = 'payment') as paid_minor
    from {{ source('staging', 'events') }}
    group by business_day, order_id
)
select business_day, order_id, due_minor, paid_minor,
    case
        when orders = 0 then 'missing_order'
        when payments = 0 then 'missing_payment'
        when currencies > 1 then 'currency_mismatch'
        when due_minor <> paid_minor then 'amount_mismatch'
        else 'matched'
    end as status
from totals