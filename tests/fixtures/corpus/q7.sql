-- q7.sql: joins the recurring group but on a DIFFERENT users key
-- (o.billing_user_id = u.id instead of o.user_id = u.id). This makes the
-- users<->orders join key unstable across the corpus: q1/q3/q6 use
-- orders.user_id = users.id, while q7 uses orders.billing_user_id = users.id.
SELECT
    u.id AS user_id,
    u.name,
    o.id AS order_id,
    o.status,
    oi.quantity,
    oi.unit_price * oi.quantity AS line_total
FROM users u
JOIN orders o ON u.id = o.billing_user_id
JOIN order_items oi ON o.id = oi.order_id
WHERE o.status IN ('completed', 'shipped')
  AND o.created_at >= DATEADD('month', -1, GETDATE())
