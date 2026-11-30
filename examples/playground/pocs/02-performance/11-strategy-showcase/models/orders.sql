SELECT order_id, customer_id, amount, status, ordered_at
FROM raw__orders.orders
WHERE order_id IS NOT NULL
