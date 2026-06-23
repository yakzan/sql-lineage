-- q2.sql: most recent order per user with average order value by country.
-- Joins: orders, users, order_items (same recurring group, different shape).
SELECT
    u.id AS user_id,
    u.name,
    u.country,
    ranked.order_id,
    ranked.amount,
    AVG(ranked.amount) OVER (PARTITION BY u.country) AS aov_by_country,
    ranked.item_count
FROM (
    SELECT
        o.id AS order_id,
        o.user_id,
        o.amount,
        o.created_at,
        COUNT(oi.id) AS item_count,
        ROW_NUMBER() OVER (PARTITION BY o.user_id ORDER BY o.created_at DESC) AS rn
    FROM orders o
    JOIN order_items oi ON o.id = oi.order_id
    WHERE o.status IN ('completed', 'shipped')
    GROUP BY o.id, o.user_id, o.amount, o.created_at
) ranked
JOIN users u ON ranked.user_id = u.id
WHERE ranked.rn = 1
  AND u.country IN ('US', 'CA', 'GB')
