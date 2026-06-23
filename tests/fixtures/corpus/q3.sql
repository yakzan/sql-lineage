-- q3.sql: two CTEs, recent orders + user tiers, final join.
-- Joins: orders, users, order_items (third occurrence of the recurring group).
WITH recent_orders AS (
    SELECT
        o.id,
        o.user_id,
        o.amount,
        o.status,
        o.created_at,
        SUM(oi.quantity) AS total_qty,
        SUM(oi.unit_price * oi.quantity) AS revenue
    FROM orders o
    JOIN users u ON o.user_id = u.id
    JOIN order_items oi ON o.id = oi.order_id
    WHERE o.created_at >= DATEADD('month', -3, GETDATE())
      AND u.country IS NOT NULL
    GROUP BY o.id, o.user_id, o.amount, o.status, o.created_at
),
user_tiers AS (
    SELECT
        u.id AS user_id,
        u.name,
        u.country,
        CASE
            WHEN SUM(ro.revenue) >= 10000 THEN 'platinum'
            WHEN SUM(ro.revenue) >= 5000 THEN 'gold'
            WHEN SUM(ro.revenue) >= 1000 THEN 'silver'
            ELSE 'bronze'
        END AS tier
    FROM users u
    JOIN recent_orders ro ON u.id = ro.user_id
    GROUP BY u.id, u.name, u.country
)
SELECT
    ut.name,
    ut.country,
    ut.tier,
    ro.id AS order_id,
    ro.status,
    ro.amount,
    ro.total_qty,
    ro.revenue
FROM user_tiers ut
JOIN recent_orders ro ON ut.user_id = ro.user_id
WHERE ro.status = 'completed'
ORDER BY ut.tier, ro.created_at DESC
