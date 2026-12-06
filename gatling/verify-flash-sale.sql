-- Checks the sold-at-most-once invariant across both services' schemas after a load run.
-- Run as the database owner:
--   docker compose exec -T postgres psql -U postgres -d resale < gatling/verify-flash-sale.sql
--   kubectl -n resale-market exec -i postgres-0 -- psql -U postgres -d resale < gatling/verify-flash-sale.sql   (kind)
-- Every "violation" row must show 0.

select 'listings with more than one CONFIRMED order' as violation, count(*) as rows
from (select listing_id from orders.orders where status = 'CONFIRMED' group by listing_id having count(*) > 1) x
union all
select 'CONFIRMED orders whose listing is not SOLD to them', count(*)
from orders.orders o join listings.listings l on l.id = o.listing_id
where o.status = 'CONFIRMED' and (l.status <> 'SOLD' or l.reserved_by_order is distinct from o.id)
union all
select 'SOLD listings without a CONFIRMED order', count(*)
from listings.listings l
where l.status = 'SOLD'
  and not exists (select 1 from orders.orders o where o.id = l.reserved_by_order and o.status = 'CONFIRMED')
union all
select 'RESERVED listings whose order has finished', count(*)
from listings.listings l join orders.orders o on o.id = l.reserved_by_order
where l.status = 'RESERVED' and o.saga_step = 'DONE'
union all
-- 0 once the system is idle; a PAYMENT_UNKNOWN order waits for the provider by design
select 'orders not finished', count(*)
from orders.orders where saga_step <> 'DONE';

select status, saga_step, count(*) as orders from orders.orders group by status, saga_step order by status, saga_step;
