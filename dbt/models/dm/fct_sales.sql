-- Гранулярность: одна исходная запись продажи.
select s.sale_id, s.sale_date as date_key,
       c.customer_key, p.product_key, e.seller_key, t.store_key,
       s.quantity, s.revenue, s.list_price
from {{ ref('stg_sales') }} s
join {{ ref('dim_customer') }} c using (customer_key)
join {{ ref('dim_product') }} p using (product_key)
join {{ ref('dim_seller') }} e using (seller_key)
join {{ ref('dim_store') }} t using (store_key)
join {{ ref('dim_date') }} d on s.sale_date = d.date_key
