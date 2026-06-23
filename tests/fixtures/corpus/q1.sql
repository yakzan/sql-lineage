-- q1.sql: active users + their completed orders, with order item totals.
-- Joins: orders, users, order_items (the recurring group).
WITH active_users AS (
    SELECT
        id,
        name,
        country,
        created_at
    FROM users
    WHERE active = true
      AND created_at >= DATEADD('day', -30, GETDATE())
)
SELECT
    u.id AS user_id,
    u.name,
    u.country,
    o.id AS order_id,
    o.status,
    o.amount,
    SUM(oi.quantity * oi.unit_price) AS item_total
FROM active_users u
JOIN orders o ON u.id = o.user_id
JOIN order_items oi ON o.id = oi.order_id
WHERE o.status = 'completed'
  AND o.created_at >= '2025-01-01'
GROUP BY u.id, u.name, u.country, o.id, o.status, o.amount
