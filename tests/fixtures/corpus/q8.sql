-- q8.sql: contains a CTE (shipped_order_summary) that is structurally
-- identical to q3.sql's recent_orders CTE — same base tables (orders, users,
-- order_items), same join keys (orders.user_id = users.id,
-- order_items.order_id = orders.id), same transformation shape (5 renamed,
-- 2 aggregated, 0 window). Different column names, different filters, same
-- structural fingerprint. This is the "same join work rebuilt in two places"
-- pattern that repeated-CTE detection should surface.
WITH shipped_order_summary AS (
    SELECT
        o.id AS order_id,
        o.user_id AS customer_id,
        o.amount AS order_value,
        o.status AS order_status,
        u.name AS customer_name,
        SUM(oi.quantity) AS total_units,
        SUM(oi.unit_price * oi.quantity) AS total_revenue
    FROM orders o
    JOIN users u ON o.user_id = u.id
    JOIN order_items oi ON o.id = oi.order_id
    WHERE o.status = 'shipped'
    GROUP BY o.id, o.user_id, o.amount, o.status, u.name
)
SELECT
    sos.customer_name,
    sos.order_status,
    sos.order_value,
    sos.total_units,
    sos.total_revenue
FROM shipped_order_summary sos
WHERE sos.total_revenue > 100
