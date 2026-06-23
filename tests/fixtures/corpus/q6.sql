-- q6.sql: compound join key (o.id = oi.order_id AND o.tenant_id = oi.tenant_id).
-- Joins: orders, users, order_items (recurring group) with a composite key.
SELECT
    u.id AS user_id,
    u.name,
    o.id AS order_id,
    o.status,
    o.amount,
    oi.quantity,
    oi.unit_price
FROM users u
JOIN orders o ON u.id = o.user_id
JOIN order_items oi
  ON o.id = oi.order_id AND o.tenant_id = oi.tenant_id
WHERE o.status = 'completed'
  AND o.tenant_id = 't1'
